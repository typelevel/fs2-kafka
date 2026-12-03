/*
 * Copyright 2018 OVO Energy Limited
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package fs2.kafka.internal.actor

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.testkit.TestControl
import fs2.Chunk
import fs2.Stream
import fs2.kafka.BaseSpec
import fs2.kafka.CommittableConsumerRecord
import fs2.kafka.CommittableOffset
import fs2.kafka.ConsumerRecord
import fs2.kafka.KafkaCommitter
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import scala.concurrent.duration.*

import cats.effect.unsafe.implicits.global

final class StateSpec extends BaseSpec {

  private val p0 = new TopicPartition("topic", 0)
  private val p1 = new TopicPartition("topic", 1)

  private val committer: KafkaCommitter[IO] =
    KafkaCommitter[IO](_ => IO.unit, IO.never)

  private def partitionGroup(
    partitions: TopicPartition*
  ): IO[PartitionGroupState[IO, String, String]] =
    PartitionGroupState.create[IO, String, String](partitions.toSet, queueSize = 2)

  private def assigned(partitions: TopicPartition*): State[IO, String, String] = {
    val group = partitionGroup(partitions: _*).unsafeRunSync()
    State.empty[IO, String, String].withGroupState(Map(partitions.toSet -> group))
  }

  private def chunk(
    partition: TopicPartition,
    offset: Long
  ): Chunk[CommittableConsumerRecord[IO, String, String]] =
    Chunk.singleton(
      CommittableConsumerRecord(
        ConsumerRecord(partition.topic, partition.partition, offset, s"$offset", s"$offset"),
        CommittableOffset(partition, new OffsetAndMetadata(offset + 1), committer)
      )
    )

  private def offsets(records: List[CommittableConsumerRecord[IO, String, String]]) =
    records.map(committable => committable.record.partition -> committable.record.offset)

  private def spilled(group: PartitionGroupState[IO, String, String]) =
    group.spillover.map { case (partition, chunks) =>
      partition -> offsets(chunks.flatMap(_.toList))
    }

  private def stalled(records: Stream[IO, CommittableConsumerRecord[IO, String, String]]) =
    records.evalMap(_ => IO.never[Unit]).compile.drain.start

  private def offset(n: Long): OffsetAndMetadata = new OffsetAndMetadata(n)

  describe("State#withRequestedCommitOffsets") {
    it("should keep the newest offset of an assigned partition") {
      val state =
        assigned(p0)
          .withRequestedCommitOffsets(Map(p0 -> offset(5)))
          .withRequestedCommitOffsets(Map(p0 -> offset(3)))

      state.requestedCommitOffsets shouldBe Map(p0 -> offset(5))
    }

    it("should ignore offsets of partitions which are not assigned") {
      val state = assigned(p0).withRequestedCommitOffsets(Map(p0 -> offset(5), p1 -> offset(7)))

      state.requestedCommitOffsets shouldBe Map(p0 -> offset(5))
    }

    it("should not keep an offset committed after its partition was revoked") {
      val (revokedState, committedOnRevoke) =
        assigned(p0, p1)
          .withRequestedCommitOffsets(Map(p1 -> offset(10)))
          .removeRequestedCommitOffsets(Set(p1))
      val state =
        revokedState
          .withGroupState(assigned(p0).partitionGroupState)
          .withRequestedCommitOffsets(Map(p1 -> offset(11)))

      committedOnRevoke shouldBe Map(p1 -> offset(10))
      state.requestedCommitOffsets shouldBe empty
    }
  }

  describe("State#withoutRequestedCommitOffsets") {
    it("should forget offsets of the given partitions") {
      val state =
        assigned(p0, p1)
          .withRequestedCommitOffsets(Map(p0 -> offset(5), p1 -> offset(7)))
          .withoutRequestedCommitOffsets(Set(p1))

      state.requestedCommitOffsets shouldBe Map(p0 -> offset(5))
    }
  }

  describe("State#withUnsubscribed") {
    it("should forget all requested offsets") {
      val state =
        assigned(p0).withRequestedCommitOffsets(Map(p0 -> offset(5))).withUnsubscribed()

      state.requestedCommitOffsets shouldBe empty
    }
  }

  describe("PartitionGroupState#enqueue") {
    it("should fit queueSize chunks for the partitions without a stream of their own") {
      val group =
        partitionGroup(p0, p1)
          .flatMap(_.enqueue(List(chunk(p0, 0), chunk(p1, 0), chunk(p1, 1))))
          .unsafeRunSync()

      group.spillover.values.flatten.size shouldBe 1
    }

    it("should fit one chunk for a partition with a stream of its own") {
      val enqueued =
        for {
          group <- partitionGroup(p0, p1)
          stream <- stalled(group.partitionRecords.apply(p0))
          _ <- IO.sleep(1.second)
          queued <- group.enqueue(List(chunk(p0, 0), chunk(p0, 1), chunk(p1, 0), chunk(p1, 1)))
          _ <- stream.cancel
        } yield spilled(queued)

      TestControl.executeEmbed(enqueued).unsafeRunSync() shouldBe Map(p0 -> List(0 -> 1L))
    }

    it("should fit queueSize chunks for the only partition of a group") {
      val enqueued =
        for {
          group <- partitionGroup(p0)
          stream <- stalled(group.partitionRecords.apply(p0))
          _ <- IO.sleep(1.second)
          queued <- group.enqueue(List(chunk(p0, 0), chunk(p0, 1), chunk(p0, 2)))
          _ <- stream.cancel
        } yield spilled(queued)

      TestControl.executeEmbed(enqueued).unsafeRunSync() shouldBe Map(p0 -> List(0 -> 2L))
    }
  }

  describe("PartitionGroupState#paused") {
    it("should pause the partitions without a stream of their own together") {
      val paused =
        partitionGroup(p0, p1)
          .flatMap(_.enqueue(List(chunk(p0, 0), chunk(p0, 1), chunk(p0, 2))))
          .flatMap(_.paused)
          .unsafeRunSync()

      paused shouldBe Set(p0, p1)
    }

    it("should pause a partition with a stream of its own while it has a chunk queued") {
      val paused =
        for {
          group <- partitionGroup(p0, p1)
          stream <- stalled(group.partitionRecords.apply(p0))
          _ <- IO.sleep(1.second)
          dequeued <- group.enqueue(List(chunk(p0, 0)))
          _ <- IO.sleep(1.second)
          pausedDequeued <- dequeued.paused
          queued <- dequeued.enqueue(List(chunk(p0, 1)))
          pausedQueued <- queued.paused
          _ <- stream.cancel
        } yield (pausedDequeued, pausedQueued)

      TestControl.executeEmbed(paused).unsafeRunSync() shouldBe ((Set.empty, Set(p0)))
    }
  }

  describe("PartitionGroupState#records") {
    it("should stream records enqueued for any partition of the group") {
      val records =
        for {
          group <- partitionGroup(p0, p1)
          records <- group.records.take(2).compile.toList.start
          _ <- IO.sleep(1.second)
          _ <- group.enqueue(List(chunk(p1, 0)))
          _ <- IO.sleep(1.second)
          _ <- group.enqueue(List(chunk(p0, 0)))
          records <- records.joinWithNever
        } yield offsets(records)

      TestControl.executeEmbed(records).unsafeRunSync() shouldBe List(1 -> 0L, 0 -> 0L)
    }
  }

  describe("PartitionGroupState#partitionRecords") {
    it("should stream records of a partition while another partition is not processed") {
      val records =
        for {
          group <- partitionGroup(p0, p1)
          streams = group.partitionRecords
          stream <- stalled(streams(p0))
          records <- streams(p1).take(1).compile.toList.start
          _ <- IO.sleep(1.second)
          queued <- group.enqueue(List(chunk(p0, 0), chunk(p0, 1), chunk(p0, 2)))
          _ <- IO.sleep(1.second)
          _ <- queued.enqueue(List(chunk(p1, 0)))
          records <- records.joinWithNever
          _ <- stream.cancel
        } yield offsets(records)

      TestControl.executeEmbed(records).unsafeRunSync() shouldBe List(1 -> 0L)
    }

    it("should not stream records of a partition in concurrent streams") {
      val records =
        for {
          group <- partitionGroup(p0, p1).flatMap(_.enqueue(List(chunk(p0, 0))))
          dequeued <- Deferred[IO, Unit]
          grouped <- group.records
            .evalMap(_ => dequeued.complete(()) >> IO.never[Unit])
            .compile
            .drain
            .start
          _ <- dequeued.get
          _ <- group.enqueue(List(chunk(p1, 0)))
          records <- group.partitionRecords.apply(p1).take(1).compile.toList
          _ <- grouped.cancel
        } yield offsets(records)

      TestControl.executeEmbed(records).unsafeRunSync() shouldBe empty
    }
  }

}
