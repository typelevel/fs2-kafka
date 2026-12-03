/*
 * Copyright 2018 OVO Energy Limited
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package fs2.kafka.internal.actor

import cats.Functor
import cats.Monad
import cats.effect.Async
import cats.effect.Deferred
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.std.Queue
import cats.effect.std.Semaphore
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import fs2.kafka.CommittableConsumerRecord
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition

private[kafka] object State {

  def empty[F[_]: Async, K, V] =
    State[F, K, V](
      Map.empty,
      false,
      false,
      Map.empty
    )

}

/**
  * Records of a partition group, waiting to be processed by the streams of the group.
  *
  * Fetched records are offered to the queue of their partition, and records which do not fit are
  * kept in the `spillover` of their partition. In a group of several partitions, a partition with a
  * stream of its own fits one chunk, so that its stream does not hold up the other streams. The
  * other partitions share room for `queueSize` chunks, so that the records of a group are bounded
  * regardless of its number of partitions. Partitions are paused while their records do not fit,
  * see [[paused]].
  *
  * Streams dequeue records in chunks, which are kept `inFlight` until the stream has emitted them
  * and the downstream has pulled past them. Streams are interrupted when the group is revoked, so
  * records in any of these places might not have been processed.
  *
  * Each stream holds a permit of the `groupSemaphore` while running. Revoking the group acquires all
  * permits, which waits for running streams to finish, and stops new streams from starting. Records
  * which have not been processed by then can be carried over to new partition groups.
  *
  * Each stream claims its partitions in `claims` while running, and only starts if none of them
  * have already been claimed, so that records of a partition are never processed by concurrent
  * streams. Streams of different partitions dequeue independently, and a stream of several
  * partitions waits on `enqueued` until records have been queued for any of them.
  */
final private[kafka] case class PartitionGroupState[F[_], K, V](
  groupSemaphore: Semaphore[F],
  claims: Ref[F, Set[Set[TopicPartition]]],
  interrupt: Deferred[F, Either[Throwable, Unit]],
  queues: Map[TopicPartition, Queue[F, Chunk[CommittableConsumerRecord[F, K, V]]]],
  queueSize: Int,
  enqueued: Queue[F, Unit],
  inFlight: Ref[F, Vector[Chunk[CommittableConsumerRecord[F, K, V]]]],
  spillover: Map[TopicPartition, List[Chunk[CommittableConsumerRecord[F, K, V]]]]
) {

  /**
    * Offers chunks to the queues of their partitions, after any spillover of
    * the partitions, and keeps the chunks which do not fit as spillover.
    */
  def enqueue(chunks: List[Chunk[CommittableConsumerRecord[F, K, V]]])(implicit
    F: Monad[F]
  ): F[PartitionGroupState[F, K, V]] =
    for {
      ownStreams <- streamedAlone
      queued <- queues.toList.traverse { case (partition, queue) => queue.size.tupleLeft(partition) }
      pending = queued.map { case (partition, _) =>
        partition -> (spillover.getOrElse(partition, Nil) ++
          chunks.filter(_.head.exists(_.offset.topicPartition == partition)))
      }
      fitting = room(pending, queued.toMap, ownStreams)
      rejected <- pending.traverse { case (partition, partitionChunks) =>
        val (accepted, rest) = partitionChunks.splitAt(fitting(partition))
        queues(partition).tryOfferN(accepted).map(notOffered => partition -> (notOffered ++ rest))
      }
      _ <- enqueued.offer(()).whenA(chunks.nonEmpty || spillover.nonEmpty)
    } yield copy(spillover = rejected.filter(_._2.nonEmpty).toMap)

  /**
    * Returns the partitions which should not be fetched, since their records do not fit. A
    * partition with a stream of its own is paused while it has queued or spillover records, and
    * the other partitions are paused together while any of them have spillover records.
    */
  def paused(implicit F: Monad[F]): F[Set[TopicPartition]] =
    streamedAlone.flatMap { ownStreams =>
      val shared = queues.keySet -- ownStreams
      ownStreams.toList
        .filterA(partition => queues(partition).size.map(_ > 0 || spillover.contains(partition)))
        .map(_.toSet ++ (if (shared.exists(spillover.contains)) shared else Set.empty))
    }

  /**
    * Returns a stream of records for all partitions in the group.
    */
  def records(implicit F: Async[F]): Stream[F, CommittableConsumerRecord[F, K, V]] =
    stream(queues.keySet)

  /**
    * Returns a stream of records for each partition in the group.
    */
  def partitionRecords(implicit
    F: Async[F]
  ): Map[TopicPartition, Stream[F, CommittableConsumerRecord[F, K, V]]] =
    queues.map { case (partition, _) => partition -> stream(Set(partition)) }

  /**
    * Waits for running streams to finish, and stops new streams from starting.
    */
  def awaitStreams: F[Unit] =
    groupSemaphore.acquireN(PartitionGroupState.StreamPermits)

  /**
    * Returns the records which have not been processed, in the order they were
    * fetched for each partition. Assumes streams have finished, see [[awaitStreams]].
    */
  def unprocessed(implicit F: Monad[F]): F[List[Chunk[CommittableConsumerRecord[F, K, V]]]] =
    for {
      queued <- queues.values.toList.flatTraverse(_.tryTakeN(None))
      dequeued <- inFlight.get
    } yield dequeued.toList ++ queued ++ spillover.values.flatten

  private def stream(partitions: Set[TopicPartition])(implicit
    F: Async[F]
  ): Stream[F, CommittableConsumerRecord[F, K, V]] =
    dequeue(partitions).flatMap(chunk => Stream.chunk(chunk) ++ Stream.exec(acknowledge(chunk)))

  private def dequeue(partitions: Set[TopicPartition])(implicit
    F: Async[F]
  ): Stream[F, Chunk[CommittableConsumerRecord[F, K, V]]] =
    withPermit(groupSemaphore.tryPermit) {
      withPermit(claim(partitions)) {
        Stream.repeatEval(lease(partitions.toList)).flatMap(Stream.emits(_))
      }
    }.interruptWhen(interrupt)

  private def claim(partitions: Set[TopicPartition])(implicit F: Monad[F]): Resource[F, Boolean] =
    Resource.make(claims.modify { claimed =>
      if (claimed.exists(_.exists(partitions))) (claimed, false) else (claimed + partitions, true)
    })(claimed => claims.update(_ - partitions).whenA(claimed))

  private def streamedAlone(implicit F: Functor[F]): F[Set[TopicPartition]] =
    claims.get.map { claimed =>
      if (queues.size > 1) claimed.filter(_.size == 1).flatten else Set.empty
    }

  private def room(
    pending: List[(TopicPartition, List[Chunk[CommittableConsumerRecord[F, K, V]]])],
    queued: Map[TopicPartition, Int],
    ownStreams: Set[TopicPartition]
  ): Map[TopicPartition, Int] = {
    val shared = queueSize - queued.collect { case (partition, n) if !ownStreams(partition) => n }.sum
    pending
      .foldLeft((shared, Map.empty[TopicPartition, Int])) {
        case ((sharedLeft, rooms), (partition, _)) if ownStreams(partition) =>
          (sharedLeft, rooms.updated(partition, 1 - queued(partition)))
        case ((sharedLeft, rooms), (partition, chunks)) =>
          val fitting = chunks.size.min(sharedLeft.max(0))
          (sharedLeft - fitting, rooms.updated(partition, fitting))
      }
      ._2
  }

  /**
    * Dequeues all queued chunks of the partitions, waiting for at least one,
    * and keeps them in-flight until they are acknowledged. A chunk is dequeued
    * if and only if it is kept in-flight.
    */
  private def lease(partitions: List[TopicPartition])(implicit
    F: Async[F]
  ): F[List[Chunk[CommittableConsumerRecord[F, K, V]]]] =
    F.uncancelable { poll =>
      val awaitQueued: F[List[Chunk[CommittableConsumerRecord[F, K, V]]]] =
        partitions match {
          case partition :: Nil => poll(queues(partition).take).map(List(_))
          case _ => poll(enqueued.take).as(Nil)
        }

      partitions
        .flatTraverse(queues(_).tryTakeN(None))
        .flatMap(chunks => if (chunks.isEmpty) awaitQueued else F.pure(chunks))
        .iterateWhile(_.isEmpty)
        .flatTap(chunks => inFlight.update(_ ++ chunks))
    }

  private def acknowledge(chunk: Chunk[CommittableConsumerRecord[F, K, V]]): F[Unit] =
    inFlight.update { chunks =>
      val index = chunks.indexWhere(_ eq chunk)
      if (index >= 0) chunks.patch(index, Nil, 1) else chunks
    }

  private def withPermit[A](permit: Resource[F, Boolean])(stream: Stream[F, A])(implicit
    F: Async[F]
  ): Stream[F, A] =
    Stream.resource(permit).flatMap { hasPermit =>
      if (hasPermit) stream else Stream.empty
    }

}

private[kafka] object PartitionGroupState {

  /**
    * Streams hold one permit each, so acquiring all permits waits for all streams to finish.
    */
  private val StreamPermits: Long = Long.MaxValue

  def create[F[_], K, V](partitions: Set[TopicPartition], queueSize: Int)(implicit
    F: Async[F]
  ): F[PartitionGroupState[F, K, V]] =
    for {
      groupSemaphore <- Semaphore[F](StreamPermits)
      claims <- Ref.of[F, Set[Set[TopicPartition]]](Set.empty)
      interrupt <- Deferred[F, Either[Throwable, Unit]]
      queues <- partitions.toList
        .traverse { partition =>
          Queue.bounded[F, Chunk[CommittableConsumerRecord[F, K, V]]](queueSize).tupleLeft(partition)
        }
        .map(_.toMap)
      enqueued <- Queue.dropping[F, Unit](1)
      inFlight <- Ref.of[F, Vector[Chunk[CommittableConsumerRecord[F, K, V]]]](Vector.empty)
    } yield PartitionGroupState(
      groupSemaphore,
      claims,
      interrupt,
      queues,
      queueSize,
      enqueued,
      inFlight,
      Map.empty
    )

}

final private[kafka] case class State[F[_], K, V](
  partitionGroupState: Map[Set[TopicPartition], PartitionGroupState[F, K, V]],
  subscribed: Boolean,
  streaming: Boolean,
  requestedCommitOffsets: Map[TopicPartition, OffsetAndMetadata]
)(implicit
  F: Async[F]
) {

  def withGroupState(s: Map[Set[TopicPartition], PartitionGroupState[F, K, V]]) =
    copy(partitionGroupState = s)

  def withUnsubscribed(): State[F, K, V] =
    copy(
      partitionGroupState = Map.empty,
      subscribed = false,
      streaming = false,
      requestedCommitOffsets = Map.empty
    )

  def withSubscribed(): State[F, K, V] = copy(subscribed = true)

  def withStreaming(): State[F, K, V] =
    copy(streaming = true)

  def assignedPartitions: Set[TopicPartition] =
    partitionGroupState.keySet.flatten

  /**
    * Records offsets to be committed on revoke. Offsets for partitions which are not currently
    * assigned are ignored: they come from commit requests handled after their partition was
    * revoked, and committing them on a later revoke would rewind the consumer group.
    */
  def withRequestedCommitOffsets(
    offsets: Map[TopicPartition, OffsetAndMetadata]
  ): State[F, K, V] = {
    val assigned = assignedPartitions
    copy(requestedCommitOffsets = offsets.foldLeft(requestedCommitOffsets) {
      case (acc, (partition, offsetAndMetadata)) =>
        val isNewer = acc.get(partition).forall(_.offset < offsetAndMetadata.offset)
        if (assigned.contains(partition) && isNewer) acc.updated(partition, offsetAndMetadata)
        else acc
    })
  }

  /**
    * Forgets requested offsets of newly assigned partitions, which may be left from an earlier
    * assignment of the same partitions.
    */
  def withoutRequestedCommitOffsets(partitions: Set[TopicPartition]): State[F, K, V] =
    copy(requestedCommitOffsets = requestedCommitOffsets -- partitions)

  def removeRequestedCommitOffsets(
    revoked: Set[TopicPartition]
  ): (State[F, K, V], Map[TopicPartition, OffsetAndMetadata]) = {
    val (toCommit, retained) =
      requestedCommitOffsets.partition { case (partition, _) => revoked.contains(partition) }
    (copy(requestedCommitOffsets = retained), toCommit)
  }

  override def toString: String =
    s"State(partitionGroupState = $partitionGroupState, subscribed = $subscribed, streaming = $streaming)"

}
