/*
 * Copyright 2018 OVO Energy Limited
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package fs2.kafka

import cats.data.NonEmptySet
import cats.effect.Deferred
import cats.effect.Fiber
import cats.effect.IO
import cats.effect.OutcomeIO
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.std.Queue
import cats.effect.std.Semaphore
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.Stream
import fs2.concurrent.SignallingRef
import fs2.kafka.consumer.KafkaConsumeChunk.CommitNow
import fs2.kafka.instances.*
import fs2.kafka.internal.converters.collection.*
import java.util.UUID
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor
import org.apache.kafka.clients.consumer.NoOffsetForPartitionException
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.TimeoutException
import org.scalatest.Assertion
import scala.collection.immutable.SortedSet
import scala.concurrent.duration.*

import cats.effect.unsafe.implicits.global

final class KafkaConsumerSpec extends BaseKafkaSpec {

  type Consumer = KafkaConsumer[IO, String, String]

  type ConsumerStream = Stream[IO, CommittableConsumerRecord[IO, String, String]]

  describe("creating consumers") {
    it("should support defined syntax") {
      val settings =
        ConsumerSettings[IO, String, String]

      KafkaConsumer.resource[IO, String, String](settings)
      KafkaConsumer[IO].resource(settings)

      KafkaConsumer.stream[IO, String, String](settings)
      KafkaConsumer[IO].stream(settings)

      KafkaConsumer[IO].toString should startWith("ConsumerPartiallyApplied$")
    }
  }

  describe("KafkaConsumer#stream") {
    it("should consume all records with subscribe") {
      withTopic { topic =>
        createTopic(topic, partitions = 3)
        val produced = (0 until 5).map(n => s"key-$n" -> s"value->$n")
        sendRecords(topic, produced)

        val consumed =
          KafkaConsumer
            .stream(consumerSettings[IO])
            .subscribeTo(topic)
            .evalTap(consumer => IO(consumer.toString should startWith("KafkaConsumer$")).void)
            .evalMap(
              IO.sleep(3.seconds).as(_)
            ) // sleep a bit to trigger potential race condition with _.stream
            .records
            .map(committable => committable.record.key -> committable.record.value)
            .interruptAfter(10.seconds) // wait some time to catch potentially duplicated records
            .compile
            .toVector
            .unsafeRunSync()

        consumed should contain theSameElementsAs produced
      }
    }

    it("should commit offsets synchronously on revoke when commitOnRevoke is enabled") {
      withTopic { topic =>
        createTopic(topic, partitions = 1)
        val produced = (0 until 5).map(n => s"key-$n" -> s"value->$n")
        sendRecords(topic, produced)

        val settings =
          consumerSettings[IO]
            .withGroupId(s"commit-on-revoke-${UUID.randomUUID()}")
            .withCommitOnRevoke(true)

        val consumedFirst =
          KafkaConsumer
            .stream(settings)
            .subscribeTo(topic)
            .records
            .evalMap(committable => committable.offset.commit.as(committable.record.key))
            .take(produced.size.toLong)
            .compile
            .toVector

        val consumedSecond =
          KafkaConsumer
            .stream(settings)
            .subscribeTo(topic)
            .records
            .map(_.record.key)
            .interruptAfter(10.seconds)
            .compile
            .toVector

        val (first, second) =
          (for {
            a <- consumedFirst
            b <- consumedSecond
          } yield (a, b)).unsafeRunSync()

        assert(first.size.toLong == produced.size.toLong && second.isEmpty)
      }
    }

    def testMultipleConsumersCorrectConsumption(
      customizeSettings: ConsumerSettings[IO, String, String] => ConsumerSettings[
        IO,
        String,
        String
      ]
    ) = {
      withTopic { topic =>
        createTopic(topic, partitions = 3)
        val produced = (0 until 5).map(n => s"key-$n" -> s"value->$n")
        sendRecords(topic, produced)

        val consumed =
          KafkaConsumer
            .stream(customizeSettings(consumerSettings[IO].withGroupId("test")))
            .subscribeTo(topic)
            .evalMap(
              IO.sleep(3.seconds).as(_)
            ) // sleep a bit to trigger potential race condition with _.stream
            .records
            .map(committable => committable.record.key -> committable.record.value)
            .interruptAfter(10.seconds) // wait some time to catch potentially duplicated records

        val res = fs2
          .Stream(
            consumed,
            consumed
          )
          .parJoinUnbounded
          .compile
          .toVector
          .unsafeRunSync()

        // duplication is currently possible.
        res.distinct should contain theSameElementsAs produced
      }
    }

    it("should consume all records at least once with subscribing for several consumers") {
      testMultipleConsumersCorrectConsumption(identity)
    }

    it("should consume all records at least once with subscribing for several consumers in graceful mode") {
      testMultipleConsumersCorrectConsumption(
        _.withRebalanceRevokeMode(RebalanceRevokeMode.Graceful)
      )
    }

    it("should consume records with assign by partitions") {
      withTopic { topic =>
        createTopic(topic, partitions = 3)
        val produced = (0 until 5).map(n => s"key-$n" -> s"value->$n")
        sendRecords(topic, produced)

        val partitions = NonEmptySet.fromSetUnsafe(SortedSet(0, 1, 2))

        val consumed =
          KafkaConsumer
            .stream(consumerSettings[IO].withGroupId("test2"))
            .evalTap(_.assign(topic, partitions))
            .evalTap(consumer => IO(consumer.toString should startWith("KafkaConsumer$")).void)
            .evalMap(
              IO.sleep(3.seconds).as(_)
            ) // sleep a bit to trigger potential race condition with _.stream
            .records
            .map(committable => committable.record.key -> committable.record.value)
            .interruptAfter(10.seconds)

        val res =
          consumed.compile.toVector.unsafeRunSync()

        res should contain theSameElementsAs produced
      }
    }

    it("should consume all records with assign without partitions") {
      withTopic { topic =>
        createTopic(topic, partitions = 3)
        val produced = (0 until 5).map(n => s"key-$n" -> s"value->$n")
        sendRecords(topic, produced)

        val consumed =
          KafkaConsumer
            .stream(consumerSettings[IO].withGroupId("test"))
            .evalTap(_.assign(topic))
            .evalMap(
              IO.sleep(3.seconds).as(_)
            ) // sleep a bit to trigger potential race condition with _.stream
            .records
            .map(committable => committable.record.key -> committable.record.value)
            .interruptAfter(10.seconds)

        val res =
          consumed.compile.toVector.unsafeRunSync()

        res should contain theSameElementsAs produced
      }
    }

    it("should consume all records to several consumers with assign") {
      withTopic { topic =>
        createTopic(topic, partitions = 3)
        val produced = (0 until 5).map(n => s"key-$n" -> s"value->$n")
        sendRecords(topic, produced)

        val consumed =
          KafkaConsumer
            .stream(consumerSettings[IO].withGroupId("test2"))
            .evalTap(_.assign(topic))
            .evalMap(
              IO.sleep(3.seconds).as(_)
            ) // sleep a bit to trigger potential race condition with _.stream
            .records
            .map(committable => committable.record.key -> committable.record.value)
            .interruptAfter(10.seconds)

        val res = fs2
          .Stream(
            consumed,
            consumed
          )
          .parJoinUnbounded
          .compile
          .toVector
          .unsafeRunSync()

        res should contain theSameElementsAs produced ++ produced
      }
    }

    it("should read from the given offset") {
      withTopic {
        seekTest(numRecords = 100, readOffset = 90)
      }
    }

    it("should fail to read from a negative offset") {
      withTopic {
        an[IllegalArgumentException] should be thrownBy seekTest(
          numRecords = 100,
          readOffset = -1
        )(_)
      }
    }

    it("should fail to read from a partition not assigned to this consumer") {
      withTopic {
        an[IllegalStateException] should be thrownBy seekTest(
          numRecords = 100,
          readOffset = 90,
          partition = Some(123)
        )(_)
      }
    }

    it("#1524 should not poll before the stream is consumed") {
      withTopic { topic =>
        createTopic(topic)
        val produced = (0 until 5).map(n => s"key-$n" -> s"value->$n")
        sendRecords(topic, produced)

        val settings =
          consumerSettings[IO]
            .withGroupId(s"no-poll-before-stream-${UUID.randomUUID()}")
            .withAutoOffsetReset(AutoOffsetReset.None)

        val partition = new TopicPartition(topic, 0)

        val consumed =
          KafkaConsumer
            .resource(settings)
            .use { consumer =>
              for {
                _ <- consumer.assign(NonEmptySet.one(partition))
                _ <- IO.sleep(3.seconds) // any poll in here races with the seek below
                _ <- consumer.seekToBeginning(List(partition))
                records <- consumer.records
                  .take(produced.size.toLong)
                  .map(committable => committable.record.key -> committable.record.value)
                  .compile
                  .toVector
              } yield records
            }
            .timeout(30.seconds)

        consumed.unsafeRunSync() should contain theSameElementsAs produced
      }
    }

    it("should commit the last processed offsets") {
      commitTest { case (_, offsetBatch) =>
        offsetBatch.commit
      }
    }

    it("should interrupt the stream when terminated") {
      withTopic { topic =>
        val consumed =
          KafkaConsumer
            .stream(consumerSettings[IO])
            .subscribeTo(topic)
            .evalTap(_.terminate)
            .flatTap(_.records)
            .evalTap(_.awaitTermination)
            .compile
            .toVector
            .unsafeRunSync()

        assert(consumed.isEmpty)
      }
    }

    it("should fail subscription operations instead of hanging when terminated") {
      withTopic { topic =>
        val result =
          KafkaConsumer
            .stream(consumerSettings[IO])
            .subscribeTo(topic)
            .evalTap(_.terminate)
            .evalTap(_.awaitTermination)
            .evalMap(_.unsubscribe.attempt)
            .compile
            .lastOrError
            .timeout(30.seconds)
            .unsafeRunSync()

        assert(result.left.exists(_.isInstanceOf[ConsumerShutdownException]))
      }
    }

    it("should unsubscribe while holding an assignment") {
      withTopic { topic =>
        createTopic(topic, partitions = 3)
        sendRecords(topic, (0 until 5).map(n => s"key-$n" -> s"value->$n"))

        val consumed =
          KafkaConsumer
            .stream(consumerSettings[IO])
            .subscribeTo(topic)
            .flatMap { consumer =>
              consumer.records.take(5) ++ Stream.exec(consumer.unsubscribe)
            }
            .compile
            .toVector
            .timeout(30.seconds)
            .unsafeRunSync()

        consumed should have size 5
      }
    }

    it("should consume after unsubscribing and subscribing again") {
      withTopic { first =>
        withTopic { second =>
          createTopic(first, partitions = 3)
          createTopic(second, partitions = 3)
          sendRecords(first, (0 until 5).map(n => s"key-$n" -> s"value->$n"))
          sendRecords(second, (5 until 10).map(n => s"key-$n" -> s"value->$n"))

          val consumed =
            KafkaConsumer
              .stream(consumerSettings[IO])
              .subscribeTo(first)
              .flatMap { consumer =>
                consumer.records.take(5) ++
                  Stream.exec(consumer.unsubscribe >> consumer.subscribeTo(second)) ++
                  consumer.records.take(5)
              }
              .map(committable => committable.record.key -> committable.record.value)
              .compile
              .toVector
              .timeout(60.seconds)
              .unsafeRunSync()

          consumed.map(_._1) should contain theSameElementsAs (0 until 10).map(n => s"key-$n")
        }
      }
    }

    it("should fail with an error if not subscribed or assigned") {
      withTopic { topic =>
        createTopic(topic, partitions = 3)

        val consumed =
          KafkaConsumer
            .stream(consumerSettings[IO])
            .records
            .compile
            .lastOrError
            .attempt
            .unsafeRunSync()

        assert(consumed.left.toOption.map(_.toString).contains(NotSubscribedException().toString))
      }
    }

    it("should fail with an error if subscribe is invalid") {
      withTopic { _ =>
        val subscribeName =
          KafkaConsumer
            .stream(consumerSettings[IO])
            .evalMap(_.subscribeTo(""))
            .compile
            .lastOrError
            .attempt
            .unsafeRunSync()

        assert(subscribeName.isLeft)

        val subscribeRegex =
          KafkaConsumer
            .stream(consumerSettings[IO])
            .subscribeTo("topic")
            .evalMap(_.subscribe("".r))
            .compile
            .lastOrError
            .attempt
            .unsafeRunSync()

        assert(subscribeRegex.isLeft)
      }
    }

    it("should fail with an error if assign is invalid") {
      withTopic { _ =>
        val assignEmptyName =
          KafkaConsumer
            .stream(consumerSettings[IO])
            .evalMap(_.assign("", NonEmptySet.fromSetUnsafe(SortedSet(0))))
            .compile
            .lastOrError
            .attempt
            .unsafeRunSync()

        assert {
          assignEmptyName.left.toOption
            .map(_.toString)
            .contains {
              "java.lang.IllegalArgumentException: Topic partitions to assign to cannot have null or empty topic"
            }
        }
      }
    }

    it("an error should occur if subscribe and assign at the same time") {
      withTopic { topic =>
        val assignWithSubscribeName =
          KafkaConsumer
            .stream(consumerSettings[IO])
            .subscribeTo(topic)
            .evalMap(_.assign(topic, NonEmptySet.fromSetUnsafe(SortedSet(0))))
            .compile
            .lastOrError
            .attempt
            .unsafeRunSync()

        assert {
          assignWithSubscribeName.left.toOption
            .map(_.toString)
            .contains {
              "java.lang.IllegalStateException: Subscription to topics, partitions and pattern are mutually exclusive"
            }
        }

        val subscribeWithAssignWithName =
          KafkaConsumer
            .stream(consumerSettings[IO])
            .evalTap(_.assign(topic, NonEmptySet.fromSetUnsafe(SortedSet(0))))
            .evalMap(_.subscribeTo(topic))
            .compile
            .lastOrError
            .attempt
            .unsafeRunSync()

        assert {
          subscribeWithAssignWithName.left.toOption
            .map(_.toString)
            .contains {
              "java.lang.IllegalStateException: Subscription to topics, partitions and pattern are mutually exclusive"
            }
        }
      }
    }

    it("should propagate consumer errors to stream") {
      withTopic { topic =>
        createTopic(topic, partitions = 3)

        val consumed =
          KafkaConsumer
            .stream {
              consumerSettings[IO].withAutoOffsetReset(AutoOffsetReset.None)
            }
            .subscribeTo(topic)
            .records
            .compile
            .lastOrError
            .attempt
            .unsafeRunSync()

        consumed.left.toOption match {
          case Some(_: NoOffsetForPartitionException) => succeed
          case Some(cause) => fail("Unexpected exception", cause)
          case None => fail(s"Unexpected result [$consumed]")
        }
      }
    }

    it("should be able to work with offsets") {
      withTopic { topic =>
        createTopic(topic)

        // Produce records in two chunks to improve chances that records get
        // assigned different timestamps.
        val produced = (0 until 100).map(n => s"key-$n" -> s"value->$n")
        sendRecords(topic, produced.take(10))
        sendRecords(topic, produced.drop(10))

        val topicPartition = new TopicPartition(topic, 0)
        val topicPartitions = Set(topicPartition)
        val timeout = 10.seconds

        KafkaConsumer
          .stream(consumerSettings[IO])
          .subscribeTo(topic)
          .flatTap { consumer =>
            consumer.records
              .take(produced.size.toLong)
              .map(_.offset)
              .chunks
              .evalMap(CommittableOffsetBatch.fromFoldable(_).commit)
          }
          .evalTap { consumer =>
            for {
              start <- consumer.beginningOffsets(topicPartitions)
              startTimeout <- consumer.beginningOffsets(topicPartitions, timeout)
              _ <- IO(assert(start == startTimeout && start == Map(topicPartition -> 0L)))
            } yield ()
          }
          .evalTap { consumer =>
            for {
              end <- consumer.endOffsets(topicPartitions)
              endTimeout <- consumer.endOffsets(topicPartitions, timeout)
              _ <- IO(
                assert(end == endTimeout && end == Map(topicPartition -> produced.size.toLong))
              )
            } yield ()
          }
          .evalTap { consumer =>
            for {
              earliest <- consumer.offsetsForTimes(Map(topicPartition -> 0L))
              earliestTimeout <- consumer.offsetsForTimes(Map(topicPartition -> 0L), timeout)
              _ <-
                IO(
                  assert(earliest == earliestTimeout && earliest(topicPartition).get.offset() == 0L)
                )
              earliestTimestampPlus1 = earliest(topicPartition).get.timestamp() + 1L
              afterEarliest <-
                consumer.offsetsForTimes(Map(topicPartition -> earliestTimestampPlus1))
              afterEarliestTimeout <-
                consumer.offsetsForTimes(Map(topicPartition -> earliestTimestampPlus1), timeout)
              topicPartitionAfterEarliest = afterEarliest(topicPartition).get
              _ <- IO(
                assert(
                  afterEarliest == afterEarliestTimeout && topicPartitionAfterEarliest
                    .offset() > 0L && topicPartitionAfterEarliest
                    .timestamp() >= earliestTimestampPlus1
                )
              )
            } yield ()
          }
          .evalTap { consumer =>
            for {
              assigned <- consumer.assignment
              _ <- IO(assert(assigned.nonEmpty))
              _ <- consumer.seekToBeginning(assigned)
              start <- assigned.toList.parTraverse(consumer.position)
              _ <- IO(start.forall(_ === 0))
              _ <- consumer.seekToEnd(assigned)
              end <- assigned.toList.parTraverse(consumer.position(_, 10.seconds))
              _ <- IO(end.sum === produced.size)
              _ <- consumer.seekToBeginning
              start <- assigned.toList.parTraverse(consumer.position)
              _ <- IO(start.forall(_ === 0))
              _ <- consumer.seekToEnd
              end <- assigned.toList.parTraverse(consumer.position(_, 10.seconds))
              _ <- IO(end.sum === produced.size)
            } yield ()
          }
          .compile
          .drain
          .unsafeRunSync()
      }
    }

    it("should return empty partition for offsets by times as None") {
      withTopic { topic =>
        createTopic(topic)

        val emptyPartition = new TopicPartition(topic, 0)
        val timeout = 10.seconds

        KafkaConsumer
          .resource(consumerSettings[IO])
          .use { consumer =>
            for {
              empty <- consumer.offsetsForTimes(Map(emptyPartition -> 0L))
              emptyTimeout <- consumer.offsetsForTimes(Map(emptyPartition -> 0L), timeout)
              expected = Map(emptyPartition -> None)
              _ <- IO(assert(empty == expected && emptyTimeout == expected))
            } yield ()
          }
          .unsafeRunSync()
      }
    }

    def seekTest(numRecords: Long, readOffset: Long, partition: Option[Int] = None)(
      topic: String
    ) = {
      createTopic(topic)

      val produced = (0L until numRecords).map(n => s"key-$n" -> s"value->$n")
      sendRecords(topic, produced)

      val consumed = (for {
        consumer <- KafkaConsumer.stream(consumerSettings[IO])
        _ <- Stream.eval(consumer.subscribeTo(topic))
        _ <- Stream.eval {
          consumer.records
            .take(Math.max(readOffset, 1))
            .map(_.offset)
            .compile
            .toList
            .map(_.last)
            .map(co => (co.topicPartition, co.offsetAndMetadata.offset()))
            .map { case (topicPartition, offset) =>
              val p = partition.map(new TopicPartition(topic, _)).getOrElse(topicPartition)
              val o = Math.min(readOffset, offset)
              (p, o)
            }
            .flatMap { case (tp, o) =>
              consumer.seek(tp, o)
            }
        }
        result <- consumer.records
          .take(numRecords - readOffset)
          .map(_.record)
          .map(record => record.key -> record.value)
      } yield result).compile.toVector.unsafeRunSync()

      consumed should contain theSameElementsAs produced.drop(readOffset.toInt)
    }
  }

  describe("KafkaConsumer#groupedPartitionsMapStream") {
    it("should handle rebalance") {
      withTopic { topic =>
        val groupId = UUID.randomUUID().toString
        val pCount = 10
        val settings = consumerSettings[IO].withGroupId(s"test-$groupId")
        val partitions = (0 until pCount).toList
        val recordsT1 = partitions.map(p => buildRecordFor(topic, p, s"r$p"))
        (for {
          _ <- IO.blocking(createTopic(topic, partitions = pCount)).toResource
          consumer01 <- consumeUsing(topic, settings)
          _ <- IO.blocking(sendRecords(recordsT1)).toResource
          _ <-
            consumer01.records.discrete
              .takeWhile(_.distinct.size != recordsT1.size) // asserts everything is read
              .compile
              .drain
              .toResource
          _ <- consumer01.records.set(Nil).toResource // reset because rebalance will trigger read from start
          consumer02 <- consumeUsing(topic, settings)
          assignment02 <- consumer02.assignments.discrete
            .takeWhile(_.flatten.size != (pCount / 2), true)
            .compile
            .last
            .map(_.toList.flatten.flatten)
            .toResource
          assignment01 <- consumer01.assignments.discrete
            .takeWhile(_.flatten.size != (pCount / 2), true)
            .compile
            .last
            .map(_.toList.flatten.flatten)
            .toResource
        } yield assert(assignment01.intersect(assignment02).isEmpty)).use_.unsafeRunSync()
      }
    }

    it("should handle limited parallelization") {
      withTopic { topic =>
        val groupId = UUID.randomUUID().toString
        val pCount = 9
        val offset = pCount + 1
        val settings =
          consumerSettings[IO].withMaxParallelism(2).withGroupId(s"test-$groupId") // set max parallelism
        val partitions = (0 until pCount).toList
        val recordsT1 = partitions.map(p => buildRecordFor(topic, p, s"r$p"))
        val recordsT2 = partitions.map(p => buildRecordFor(topic, p, s"r${p + offset}"))

        (for {
          _ <- IO.blocking(createTopic(topic, partitions = pCount)).toResource
          consumer01 <- consumeUsing(topic, settings)
          _ <- IO.blocking(sendRecords(recordsT1)).toResource
          _ <-
            consumer01.records.discrete
              .takeWhile(_.distinct.size != recordsT1.size) // asserts everything is read
              .compile
              .drain
              .toResource
          _ <- consumer01.records.set(Nil).toResource // reset because rebalance will trigger read from start
          consumer02 <- consumeUsing(topic, settings)

          _ <- consumer02.assignments.discrete.takeWhile(_.isEmpty).compile.drain.toResource
          _ <- IO.blocking(sendRecords(recordsT2)).toResource
          _ <- List(
            consumer01.records.discrete.void,
            consumer02.records.discrete.void
          ).parJoinUnbounded
            .evalMap(_ => (consumer01.records.get -> consumer02.records.get).mapN(_ ++ _))
            .takeWhile(_.distinct.size != (recordsT1.size + recordsT2.size)) // asserts everything is read
            .compile
            .drain
            .toResource
          assignment01 <- consumer01.assignments.get.toResource
          assignment02 <- consumer02.assignments.get.toResource
        } yield {
          assert(
            assignment01.size <= 2
          ) // there should be no more than 2 groups ever due to limit parallelization
          assert(
            assignment02.size <= 2
          ) // there should be no more than 2 groups ever due to limit parallelization
        }).use_.unsafeRunSync()
      }
    }

    it("should handle rebalance with CooperativeStickyAssignor") {
      withTopic { topic =>
        createTopic(topic, partitions = 3)
        val produced1 = (0 until 100).map(n => s"key-$n" -> s"value->$n")
        val produced2 = (100 until 200).map(n => s"key-$n" -> s"value->$n")
        val producedTotal = produced1.size.toLong + produced2.size.toLong
        type ConsumerRecord = CommittableConsumerRecord[IO, String, String]
        def startConsumer(
          consumedRef: Ref[IO, List[CommittableConsumerRecord[IO, String, String]]],
          assignRef: Ref[IO, List[Set[Set[TopicPartition]]]],
          finalized: Ref[IO, List[Set[TopicPartition]]]
        ): Stream[IO, Unit] = {
          (for {
            consumer <- KafkaConsumer.stream(
              consumerSettings[IO].withProperties(
                ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG -> classOf[
                  CooperativeStickyAssignor
                ].getName
              )
            )
            _ <- Stream.eval(consumer.subscribeTo(topic))
            assignments <- consumer.groupedPartitionsMapStream
            partitions = assignments.toList.map(x => x._1)
            updateAssignF = assignRef.update(l => l :+ partitions.toSet)
            _ <- Stream.eval(updateAssignF)
            processing = assignments.toList
              .map { case (tp, stream) =>
                stream
                  .evalMap(r => consumedRef.update(l => l :+ r))
                  .onFinalize(finalized.update(_ :+ tp))
              }
            stream <- Stream.emits(processing)
          } yield stream).parJoinUnbounded
        }

        (for {
          consumedRef01 <- SignallingRef.of[IO, List[ConsumerRecord]](List.empty).toResource
          consumedRef02 <- SignallingRef.of[IO, List[ConsumerRecord]](List.empty).toResource
          assignmentRef01 <-
            SignallingRef.of[IO, List[Set[Set[TopicPartition]]]](List.empty).toResource
          assignmentRef02 <-
            SignallingRef.of[IO, List[Set[Set[TopicPartition]]]](List.empty).toResource
          finalized01 <- Ref.of[IO, List[Set[TopicPartition]]](Nil).toResource
          finalized02 <- Ref.of[IO, List[Set[TopicPartition]]](Nil).toResource
          _ <- SignallingRef.of[IO, Map[String, Int]](Map.empty).toResource
          _ <- IO(sendRecords(topic, produced1)).toResource
          _ <- startConsumer(consumedRef01, assignmentRef01, finalized01).compile.drain.background
          _ <- consumedRef01.discrete
            .takeWhile(_.map(_.record.key).distinct.size != produced1.size)
            .compile
            .drain
            .toResource
          _ <- startConsumer(consumedRef02, assignmentRef02, finalized02).compile.drain.background
          _ <- assignmentRef02.discrete
            .takeWhile(_.lastOption.fold(true)(_.isEmpty))
            .compile
            .drain
            .toResource
          _ <- IO(sendRecords(topic, produced2)).toResource
          recordsF = (consumedRef01.get, consumedRef02.get).tupled.map { case (a, b) => a ++ b }
          records <-
            Stream
              .repeatEval(recordsF)
              .metered(500.millis)
              .takeWhile(records => records.map(_.record.key).distinct.size < producedTotal, true)
              .compile
              .lastOrError
              .toResource
          assignment01 <- assignmentRef01.get.toResource
          assignment02 <- assignmentRef02.get.toResource
          finalizedPartitions01 <- finalized01.get.toResource
          finalizedPartitions02 <- finalized02.get.toResource
        } yield {
          val assignments = (assignment01.last.flatten.toList ++ assignment02.last.flatten.toList)
            .map(_.partition())
            .sorted
          assert(records.map(_.record.key).distinct.size.toLong == producedTotal)
          assert(assignments.toSet == Set(0, 1, 2))
          assert(finalizedPartitions01.size == 1) // we expect only one revoke event
          assert(finalizedPartitions01.head.size == 1) // only one partition should be revoked
          assert(finalizedPartitions02.size == 0)
        }).use_.unsafeRunSync()
      }
    }

    it("should handle rebalance with CooperativeStickyAssignor with limited parallelism") {
      withTopic { topic =>
        createTopic(topic, partitions = 3)
        val produced1 = (0 until 100).map(n => s"key-$n" -> s"value->$n")
        val produced2 = (100 until 200).map(n => s"key-$n" -> s"value->$n")
        val producedTotal = produced1.size.toLong + produced2.size.toLong
        type ConsumerRecord = CommittableConsumerRecord[IO, String, String]
        def startConsumer(
          consumedRef: Ref[IO, List[CommittableConsumerRecord[IO, String, String]]],
          assignRef: Ref[IO, List[Set[Set[TopicPartition]]]],
          finalized: Ref[IO, List[Set[TopicPartition]]]
        ): Stream[IO, Unit] = {
          (for {
            consumer <- KafkaConsumer.stream(
              consumerSettings[IO]
                .withProperties(
                  ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG -> classOf[
                    CooperativeStickyAssignor
                  ].getName
                )
                .withMaxParallelism(1)
            )
            _ <- Stream.eval(consumer.subscribeTo(topic))
            assignments <- consumer.groupedPartitionsMapStream
            partitions = assignments.toList.map(x => x._1)
            updateAssignF = assignRef.update(l => l :+ partitions.toSet)
            _ <- Stream.eval(updateAssignF)
            processing = assignments.toList
              .map { case (tp, stream) =>
                stream
                  .evalMap(r => consumedRef.update(l => l :+ r))
                  .onFinalize(finalized.update(_ :+ tp))
              }
            stream <- Stream.emits(processing)
          } yield stream).parJoinUnbounded
        }

        (for {
          consumedRef01 <- SignallingRef.of[IO, List[ConsumerRecord]](List.empty).toResource
          consumedRef02 <- SignallingRef.of[IO, List[ConsumerRecord]](List.empty).toResource
          assignmentRef01 <-
            SignallingRef.of[IO, List[Set[Set[TopicPartition]]]](List.empty).toResource
          assignmentRef02 <-
            SignallingRef.of[IO, List[Set[Set[TopicPartition]]]](List.empty).toResource
          finalized01 <- Ref.of[IO, List[Set[TopicPartition]]](Nil).toResource
          finalized02 <- Ref.of[IO, List[Set[TopicPartition]]](Nil).toResource
          _ <- SignallingRef.of[IO, Map[String, Int]](Map.empty).toResource
          _ <- IO(sendRecords(topic, produced1)).toResource
          _ <- startConsumer(consumedRef01, assignmentRef01, finalized01).compile.drain.background
          _ <- consumedRef01.discrete
            .takeWhile(_.map(_.record.key).distinct.size != produced1.size)
            .compile
            .drain
            .toResource
          _ <- startConsumer(consumedRef02, assignmentRef02, finalized02).compile.drain.background
          _ <- assignmentRef02.discrete
            .takeWhile(_.lastOption.fold(true)(_.isEmpty))
            .compile
            .drain
            .toResource
          _ <- IO(sendRecords(topic, produced2)).toResource
          recordsF = (consumedRef01.get, consumedRef02.get).tupled.map { case (a, b) => a ++ b }
          records <-
            Stream
              .repeatEval(recordsF)
              .metered(500.millis)
              .takeWhile(records => records.map(_.record.key).distinct.size < producedTotal, true)
              .compile
              .lastOrError
              .toResource
          assignment01 <- assignmentRef01.get.toResource
          assignment02 <- assignmentRef02.get.toResource
          finalizedPartitions01 <- finalized01.get.toResource
          finalizedPartitions02 <- finalized02.get.toResource
        } yield {
          val assignments = (assignment01.last.flatten.toList ++ assignment02.last.flatten.toList)
            .map(_.partition())
            .sorted
          assert(records.map(_.record.key).distinct.size.toLong == producedTotal)
          assert(assignments.toSet == Set(0, 1, 2))
          assert(finalizedPartitions01.size == 1) // we expect only one revoke event
          assert(finalizedPartitions01.head.size == 3) // the whole group should have been revoked
          assert(finalizedPartitions02.size == 0)
        }).use_.unsafeRunSync()
      }
    }

    it("#1562 should not lose records when partition groups are split on rebalance") {
      testRealignmentWithInFlightRecords(secondConsumerJoins = true)(_.groupedPartitionsMapStream)
    }

    it("#1562 should not lose records when partition groups are merged on rebalance") {
      testRealignmentWithInFlightRecords(secondConsumerJoins = false)(_.groupedPartitionsMapStream)
    }

    it("should process records of an assigned partition in one stream in order") {
      testAssignedPartitionsProcessedInOrder(identity)(_.groupedPartitionsMapStream)
    }

    it("should close all old streams on rebalance") {
      withTopic { topic =>
        val numPartitions = 3
        createTopic(topic, partitions = numPartitions)

        val stream =
          KafkaConsumer.stream(consumerSettings[IO].withGroupId("test")).subscribeTo(topic)

        (for {
          stopSignal <- SignallingRef[IO, Boolean](false)
          closedStreamsRef <- Ref[IO].of(Vector.empty[Int])
          assignmentNumRef <- Ref[IO].of(1)
          _ <- stream
            .flatMap(_.groupedPartitionsMapStream)
            .filter(_.nonEmpty)
            .evalMap { assignment =>
              assignmentNumRef
                .getAndUpdate(_ + 1)
                .map { assignmentNum =>
                  if (assignmentNum == 1) {
                    Stream
                      .emits(
                        assignment.map { case (partitions, partitionStream) =>
                          partitionStream.onFinalize {
                            partitions.toList
                              .traverse_(partition => closedStreamsRef.update(_ :+ partition.partition()))
                          }
                        }.toList
                      )
                      .covary[IO]
                  } else if (assignmentNum == 2) {
                    Stream.eval(stopSignal.set(true)) >> Stream.empty.covary[IO]
                  } else {
                    Stream.empty.covary[IO]
                  }
                }
            }
            .flatten
            .parJoinUnbounded
            .concurrently(
              // run second stream to start a rebalance after initial rebalance, default timeout is 3 secs
              Stream.sleep[IO](5.seconds) >> stream.records
            )
            .interruptWhen(stopSignal)
            .compile
            .drain
          closedStreams <- closedStreamsRef.get
        } yield assert(closedStreams.toSet == Set(0, 1, 2))).unsafeRunSync()
      }
    }

    it("should handle multiple rebalances with multiple instances under load #532") {
      withTopic { topic =>
        val numPartitions = 3
        createTopic(topic, partitions = numPartitions)

        val produced = (0 until 10000).map(n => s"key-$n" -> s"value->$n")
        sendRecords(topic, produced)

        def run(instance: Int, allAssignments: SignallingRef[IO, Map[Int, Set[Int]]]): IO[Unit] =
          KafkaConsumer
            .stream(consumerSettings[IO].withGroupId("test"))
            .subscribeTo(topic)
            .flatMap(_.groupedPartitionsMapStream)
            .flatMap { assignment =>
              Stream.eval(allAssignments.update { current =>
                current.updated(instance, assignment.keySet.flatten.map(_.partition()))
              }) >> Stream
                .emits(
                  assignment.map { case (_, partitionStream) =>
                    partitionStream.evalMap(_ => IO.sleep(10.millis)) // imitating some work
                  }.toList
                )
                .parJoinUnbounded
            }
            .compile
            .drain

        def checkAssignments(
          allAssignments: SignallingRef[IO, Map[Int, Set[Int]]]
        )(instances: Set[Int]) =
          allAssignments.discrete
            .filter { state =>
              state.keySet == instances &&
              instances.forall { instance =>
                state.get(instance).exists(_.nonEmpty)
              } && state.values.toList.flatMap(_.toList).sorted == List(0, 1, 2)
            }
            .take(1)
            .compile
            .drain

        (for {
          allAssignments <- SignallingRef[IO, Map[Int, Set[Int]]](Map.empty)
          check = checkAssignments(allAssignments)(_)
          fiber0 <- run(0, allAssignments).start
          _ <- check(Set(0))
          fiber1 <- run(1, allAssignments).start
          _ <- check(Set(0, 1))
          fiber2 <- run(2, allAssignments).start
          _ <- check(Set(0, 1, 2))
          _ <- fiber2.cancel
          _ <- allAssignments.update(_ - 2)
          _ <- check(Set(0, 1))
          _ <- fiber1.cancel
          _ <- allAssignments.update(_ - 1)
          _ <- check(Set(0))
          _ <- fiber0.cancel
        } yield succeed).unsafeRunSync()
      }
    }
  }

  describe("KafkaConsumer#partitionsMapStream") {
    it("should handle rebalance") {
      withTopic { topic =>
        createTopic(topic, partitions = 3)
        val produced1 = (0 until 100).map(n => s"key-$n" -> s"value->$n")
        val produced2 = (100 until 200).map(n => s"key-$n" -> s"value->$n")
        val producedTotal = produced1.size.toLong + produced2.size.toLong

        def startConsumer(
          consumedQueue: Queue[IO, CommittableConsumerRecord[IO, String, String]],
          stopSignal: SignallingRef[IO, Boolean]
        ): IO[Fiber[IO, Throwable, Vector[Set[Int]]]] =
          Ref[IO]
            .of(Vector.empty[Set[Int]])
            .flatMap { assignedPartitionsRef =>
              KafkaConsumer
                .stream(consumerSettings[IO])
                .subscribeTo(topic)
                .flatMap(_.partitionsMapStream)
                .filter(_.nonEmpty)
                .evalMap { assignment =>
                  assignedPartitionsRef
                    .update(_ :+ assignment.keySet.map(_.partition()))
                    .as {
                      Stream
                        .emits(
                          assignment.map { case (_, stream) =>
                            stream.evalMap(consumedQueue.offer)
                          }.toList
                        )
                        .covary[IO]
                    }
                }
                .flatten
                .parJoinUnbounded
                .interruptWhen(stopSignal)
                .compile
                .drain >> assignedPartitionsRef.get
            }
            .start

        (for {
          stopSignal <- SignallingRef[IO, Boolean](false)
          queue <- Queue.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
          ref <- Ref.of[IO, Map[String, Int]](Map.empty)
          fiber1 <- startConsumer(queue, stopSignal)
          _ <- IO.sleep(5.seconds)
          _ <- IO(sendRecords(topic, produced1))
          fiber2 <- startConsumer(queue, stopSignal)
          _ <- IO.sleep(5.seconds)
          _ <- IO(sendRecords(topic, produced2))
          _ <- Stream
            .fromQueueUnterminated(queue)
            .evalMap { committable =>
              ref.modify { counts =>
                val key = committable.record.key
                val newCounts = counts.updated(key, counts.getOrElse(key, 0) + 1)
                (newCounts, newCounts)
              }
            }
            .takeWhile(_.size < 200)
            .timeout(20.seconds)
            .compile
            .drain
            .guarantee(stopSignal.set(true))
          consumer1assignments <- fiber1.joinWithNever
          consumer2assignments <- fiber2.joinWithNever
          keys <- ref.get
        } yield {
          assert {
            keys.size.toLong == producedTotal && {
              keys == (0 until 200).map { n =>
                s"key-$n" -> (if (n < 100) 2 else 1)
              }.toMap
            } &&
            consumer1assignments.size == 2 &&
            consumer1assignments(0) == Set(0, 1, 2) &&
            consumer1assignments(1).size < 3 &&
            consumer2assignments.size == 1 &&
            consumer2assignments(0).size < 3 &&
            consumer1assignments(1) ++ consumer2assignments(0) == Set(0, 1, 2)
          }
        }).unsafeRunSync()
      }
    }

    it("should handle rebalance with CooperativeStickyAssignor") {
      withTopic { topic =>
        createTopic(topic, partitions = 3)
        val produced1 = (0 until 100).map(n => s"key-$n" -> s"value->$n")
        val produced2 = (100 until 200).map(n => s"key-$n" -> s"value->$n")
        val producedTotal = produced1.size.toLong + produced2.size.toLong

        def startConsumer(
          consumedQueue: Queue[IO, CommittableConsumerRecord[IO, String, String]],
          stopSignal: SignallingRef[IO, Boolean]
        ): IO[Fiber[IO, Throwable, Vector[Set[Int]]]] =
          Ref[IO]
            .of(Vector.empty[Set[Int]])
            .flatMap { assignedPartitionsRef =>
              KafkaConsumer
                .stream(
                  consumerSettings[IO].withProperties(
                    ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG -> classOf[
                      CooperativeStickyAssignor
                    ].getName
                  )
                )
                .subscribeTo(topic)
                .flatMap(_.partitionsMapStream)
                .filter(_.nonEmpty)
                .evalMap { assignment =>
                  assignedPartitionsRef
                    .update(_ :+ assignment.keySet.map(_.partition()))
                    .as {
                      Stream
                        .emits(
                          assignment.map { case (_, stream) =>
                            stream.evalMap(consumedQueue.offer)
                          }.toList
                        )
                        .covary[IO]
                    }
                }
                .flatten
                .parJoinUnbounded
                .interruptWhen(stopSignal)
                .compile
                .drain >> assignedPartitionsRef.get
            }
            .start

        (for {
          stopSignal <- SignallingRef[IO, Boolean](false)
          queue <- Queue.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
          ref <- Ref.of[IO, Map[String, Int]](Map.empty)
          fiber1 <- startConsumer(queue, stopSignal)
          _ <- IO.sleep(5.seconds)
          _ <- IO(sendRecords(topic, produced1))
          fiber2 <- startConsumer(queue, stopSignal)
          _ <- IO.sleep(5.seconds)
          _ <- IO(sendRecords(topic, produced2))
          _ <- Stream
            .fromQueueUnterminated(queue)
            .evalMap { committable =>
              ref.modify { counts =>
                val key = committable.record.key
                val newCounts = counts.updated(key, counts.getOrElse(key, 0) + 1)
                (newCounts, newCounts)
              }
            }
            .takeWhile(_.size < 200)
            .timeout(20.seconds)
            .compile
            .drain
            .guarantee(stopSignal.set(true))
          consumer1assignments <- fiber1.joinWithNever
          consumer2assignments <- fiber2.joinWithNever
          keys <- ref.get
        } yield {
          assert {
            keys.size.toLong == producedTotal &&
            keys.values.sum == 236 &&
            consumer1assignments.size == 1 &&
            consumer1assignments(0) == Set(0, 1, 2) &&
            consumer2assignments.size == 1 &&
            consumer2assignments(0) == Set(2)
          }
        }).unsafeRunSync()
      }
    }

    it("#1562 should not lose records when partition groups are split on rebalance") {
      testRealignmentWithInFlightRecords(secondConsumerJoins = true)(
        _.partitionsMapStream.map(_.map { case (partition, stream) => Set(partition) -> stream })
      )
    }

    it("#1562 should not lose records when partition groups are merged on rebalance") {
      testRealignmentWithInFlightRecords(secondConsumerJoins = false)(
        _.partitionsMapStream.map(_.map { case (partition, stream) => Set(partition) -> stream })
      )
    }

    it("should not block a partition when another partition of the group is not processed") {
      withTopic { topic =>
        createTopic(topic, partitions = 2)
        val unprocessed = (0 until 3000).map(n => buildRecordFor(topic, 0, s"unprocessed-$n"))
        val processed = (0 until 1000).map(n => buildRecordFor(topic, 1, s"processed-$n"))
        sendRecords(unprocessed)

        val consumed =
          for {
            stalled <- Deferred[IO, Unit]
            consumed <- SignallingRef[IO, Set[String]](Set.empty)
            _ <- KafkaConsumer
              .stream(
                consumerSettings[IO]
                  .withGroupId(s"blocking-${UUID.randomUUID()}")
                  .withMaxParallelism(1)
              )
              .evalTap(_.assign(topic))
              .flatMap(_.partitionsMapStream)
              .flatMap(Stream.iterable(_))
              .map { case (partition, stream) =>
                if (partition.partition == 0)
                  stream.evalMap(_ => stalled.complete(()) >> IO.never[Unit])
                else
                  stream.evalMap(committable => consumed.update(_ + committable.record.key))
              }
              .parJoinUnbounded
              .concurrently(Stream.eval(stalled.get >> IO(sendRecords(processed))))
              .interruptWhen(consumed.map(_.size == processed.size))
              .compile
              .drain
              .timeoutTo(30.seconds, IO.unit)
            consumed <- consumed.get
          } yield consumed

        consumed.unsafeRunSync().size shouldBe processed.size
      }
    }

    it("should process records of an assigned partition in one stream in order") {
      testAssignedPartitionsProcessedInOrder(_.withMaxParallelism(1))(
        _.partitionsMapStream.map(_.map { case (partition, stream) => Set(partition) -> stream })
      )
    }

    it("should close all old streams on rebalance") {
      withTopic { topic =>
        val numPartitions = 3
        createTopic(topic, partitions = numPartitions)

        val stream =
          KafkaConsumer.stream(consumerSettings[IO].withGroupId("test")).subscribeTo(topic)

        (for {
          stopSignal <- SignallingRef[IO, Boolean](false)
          closedStreamsRef <- Ref[IO].of(Vector.empty[Int])
          assignmentNumRef <- Ref[IO].of(1)
          _ <- stream
            .flatMap(_.partitionsMapStream)
            .filter(_.nonEmpty)
            .evalMap { assignment =>
              assignmentNumRef
                .getAndUpdate(_ + 1)
                .map { assignmentNum =>
                  if (assignmentNum == 1) {
                    Stream
                      .emits(
                        assignment.map { case (partition, partitionStream) =>
                          partitionStream.onFinalize {
                            closedStreamsRef.update(_ :+ partition.partition())
                          }
                        }.toList
                      )
                      .covary[IO]
                  } else if (assignmentNum == 2) {
                    Stream.eval(stopSignal.set(true)) >> Stream.empty.covary[IO]
                  } else {
                    Stream.empty.covary[IO]
                  }
                }
            }
            .flatten
            .parJoinUnbounded
            .concurrently(
              // run second stream to start a rebalance after initial rebalance, default timeout is 3 secs
              Stream.sleep[IO](5.seconds) >> stream.records
            )
            .interruptWhen(stopSignal)
            .compile
            .drain
          closedStreams <- closedStreamsRef.get
        } yield assert(closedStreams.toSet == Set(0, 1, 2))).unsafeRunSync()
      }
    }

    it("should handle multiple rebalances with multiple instances under load #532") {
      withTopic { topic =>
        val numPartitions = 3
        createTopic(topic, partitions = numPartitions)

        val produced = (0 until 10000).map(n => s"key-$n" -> s"value->$n")
        sendRecords(topic, produced)

        def run(instance: Int, allAssignments: SignallingRef[IO, Map[Int, Set[Int]]]): IO[Unit] =
          KafkaConsumer
            .stream(consumerSettings[IO].withGroupId("test"))
            .subscribeTo(topic)
            .flatMap(_.partitionsMapStream)
            .flatMap { assignment =>
              Stream.eval(allAssignments.update { current =>
                current.updated(instance, assignment.keySet.map(_.partition()))
              }) >> Stream
                .emits(
                  assignment.map { case (_, partitionStream) =>
                    partitionStream.evalMap(_ => IO.sleep(10.millis)) // imitating some work
                  }.toList
                )
                .parJoinUnbounded
            }
            .compile
            .drain

        def checkAssignments(
          allAssignments: SignallingRef[IO, Map[Int, Set[Int]]]
        )(instances: Set[Int]) =
          allAssignments.discrete
            .filter { state =>
              state.keySet == instances &&
              instances.forall { instance =>
                state.get(instance).exists(_.nonEmpty)
              } && state.values.toList.flatMap(_.toList).sorted == List(0, 1, 2)
            }
            .take(1)
            .compile
            .drain

        (for {
          allAssignments <- SignallingRef[IO, Map[Int, Set[Int]]](Map.empty)
          check = checkAssignments(allAssignments)(_)
          fiber0 <- run(0, allAssignments).start
          _ <- check(Set(0))
          fiber1 <- run(1, allAssignments).start
          _ <- check(Set(0, 1))
          fiber2 <- run(2, allAssignments).start
          _ <- check(Set(0, 1, 2))
          _ <- fiber2.cancel
          _ <- allAssignments.update(_ - 2)
          _ <- check(Set(0, 1))
          _ <- fiber1.cancel
          _ <- allAssignments.update(_ - 1)
          _ <- check(Set(0))
          _ <- fiber0.cancel
        } yield succeed).unsafeRunSync()
      }
    }

    it("should emit manually assigned partitions once") {
      withTopic { topic =>
        createTopic(topic, partitions = 3)

        val assignments =
          KafkaConsumer
            .stream(consumerSettings[IO])
            .evalTap(_.assign(topic))
            .flatMap(_.partitionsMapStream)
            .map(_.keySet)
            .interruptAfter(3.seconds)
            .compile
            .toList
            .unsafeRunSync()

        assignments shouldBe List((0 until 3).map(new TopicPartition(topic, _)).toSet)
      }
    }

    it("should emit partitions assigned before consuming started once") {
      withTopic { topic =>
        createTopic(topic, partitions = 3)

        val assignments =
          KafkaConsumer
            .stream(consumerSettings[IO].withGroupId(s"assigned-${UUID.randomUUID()}"))
            .subscribeTo(topic)
            .evalTap(_.assignmentStream.filter(_.nonEmpty).head.compile.drain)
            .flatMap(_.partitionsMapStream)
            .map(_.keySet)
            .interruptAfter(3.seconds)
            .compile
            .toList
            .unsafeRunSync()

        assignments shouldBe List((0 until 3).map(new TopicPartition(topic, _)).toSet)
      }
    }
  }

  describe("KafkaConsumer#assignmentStream") {
    it("should stream assignment updates to listeners") {
      withTopic { topic =>
        createTopic(topic, partitions = 3)
        val consumer =
          for {
            queue <- Stream.eval(Queue.unbounded[IO, Option[SortedSet[TopicPartition]]])
            _ <- KafkaConsumer
              .stream(consumerSettings[IO])
              .subscribeTo(topic)
              .evalMap { consumer =>
                consumer.stream.drain
                  .mergeHaltBoth(
                    consumer.assignmentStream.evalMap(as => queue.offer(Some(as)))
                  )
                  .compile
                  .drain
                  .start
                  .void
              }
          } yield queue

        (for {
          queue1 <- consumer
          _ <- Stream.eval(IO.sleep(5.seconds))
          queue2 <- consumer
          _ <- Stream.eval(IO.sleep(5.seconds))
          _ <- Stream.eval(queue1.offer(None))
          _ <- Stream.eval(queue2.offer(None))
          consumer1Updates <- Stream.eval(
            Stream.fromQueueNoneTerminated(queue1).compile.toList
          )
          consumer2Updates <- Stream.eval(
            Stream.fromQueueNoneTerminated(queue2).compile.toList
          )
        } yield {
          // Startup assignments (zero), initial assignments (all topics),
          // revoke all on 2nd joining (zero), assign rebalanced set (< 3)
          assert(consumer1Updates.length == 4)
          assert(consumer1Updates.head.isEmpty)
          assert(consumer1Updates(1).size == 3)
          assert(consumer1Updates(2).isEmpty)
          assert(consumer1Updates(3).size < 3)
          // Startup assignments (zero), initial assignments (< 3)
          assert(consumer2Updates.length == 2)
          assert(consumer2Updates.head.isEmpty)
          assert(consumer2Updates(1).size < 3)
          assert((consumer1Updates(3) ++ consumer2Updates(1)) == consumer1Updates(1))
        }).compile.drain.unsafeRunSync()
      }
    }

    it("should stream assignment updates to listeners when using CooperativeStickyAssignor") {
      withTopic { topic =>
        createTopic(topic, partitions = 3)
        val consumer =
          for {
            queue <- Stream.eval(Queue.unbounded[IO, Option[SortedSet[TopicPartition]]])
            _ <- KafkaConsumer
              .stream(
                consumerSettings[IO].withProperties(
                  ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG -> classOf[
                    CooperativeStickyAssignor
                  ].getName
                )
              )
              .subscribeTo(topic)
              .evalMap { consumer =>
                consumer.stream.drain
                  .mergeHaltBoth(
                    consumer.assignmentStream.evalMap(as => queue.offer(Some(as)))
                  )
                  .compile
                  .drain
                  .start
                  .void
              }
          } yield queue

        (for {
          queue1 <- consumer
          _ <- Stream.eval(IO.sleep(5.seconds))
          queue2 <- consumer
          _ <- Stream.eval(IO.sleep(5.seconds))
          _ <- Stream.eval(queue1.offer(None))
          _ <- Stream.eval(queue2.offer(None))
          consumer1Updates <- Stream.eval(
            Stream.fromQueueNoneTerminated(queue1).compile.toList
          )
          consumer2Updates <- Stream.eval(
            Stream.fromQueueNoneTerminated(queue2).compile.toList
          )
          _ <- Stream.eval(IO(assert {
            // Startup assignment (zero), initial assignment (all partitions),
            // minimal revocation when 2nd joins (keep two)
            consumer1Updates.length == 3 &&
            consumer1Updates.head.isEmpty &&
            consumer1Updates(1).size == 3 &&
            consumer1Updates(2).size == 2 &&
            // Startup assignments (zero), initial assignments (one)
            consumer2Updates.length == 2 &&
            consumer2Updates.head.isEmpty &&
            consumer2Updates(1).size == 1 &&
            (consumer1Updates(2) ++ consumer2Updates(1)) == consumer1Updates(1)
          }))
        } yield ()).compile.drain.unsafeRunSync()
      }
    }

    it("begin from the current assignments") {
      withTopic { topic =>
        createTopic(topic, partitions = 3)

        (for {
          consumer <- KafkaConsumer.stream(consumerSettings[IO]).subscribeTo(topic)
          _ <- Stream.eval(IO.sleep(5.seconds)).concurrently(consumer.records)
          queue <- Stream.eval(Queue.unbounded[IO, Option[SortedSet[TopicPartition]]])
          _ <- Stream.eval(
            consumer.assignmentStream.evalTap(as => queue.offer(Some(as))).compile.drain.start
          )
          _ <- Stream.eval(IO.sleep(5.seconds))
          _ <- Stream.eval(queue.offer(None))
          updates <- Stream.eval(Stream.fromQueueNoneTerminated(queue).compile.toList)
          _ <- Stream.eval(IO(assert {
            updates.length == 1 && updates.head.size == 3
          }))
        } yield ()).compile.drain.unsafeRunSync()
      }
    }
  }

  describe("KafkaConsumer#stopConsuming") {
    it("should gracefully stop running stream") {
      withTopic { topic =>
        createTopic(topic)
        val messages = 20
        val produced1 = (0 until messages).map(n => n.toString -> n.toString).toVector
        val produced2 = (messages until messages * 2).map(n => n.toString -> n.toString).toVector
        sendRecords(topic, produced1)

        // all messages from a single poll batch should land into one chunk
        val settings = consumerSettings[IO].withMaxPollRecords(messages)

        val run = for {
          consumedRef <- Ref[IO].of(Vector.empty[(String, String)])
          _ <- KafkaConsumer
            .resource(settings)
            .use { consumer =>
              for {
                _ <- consumer.subscribeTo(topic)
                _ <- consumer.records
                  .evalMap { msg =>
                    consumedRef
                      .getAndUpdate(_ :+ (msg.record.key -> msg.record.value))
                      .flatMap { prevConsumed =>
                        if (prevConsumed.isEmpty) {
                          // stop consuming right after the first message was received and publish a new batch
                          consumer.stopConsuming >> IO(sendRecords(topic, produced2))
                        } else IO.unit
                      } >> msg.offset.commit
                  }
                  .compile
                  .drain
              } yield ()
            }
          consumed <- consumedRef.get
        } yield consumed

        val consumed = run.timeout(15.seconds).unsafeRunSync()

        // only messages from the first batch (before stopConsuming was called) should be received
        assert(consumed == produced1)
      }
    }

    it("should stop running stream even when there is no data in it") {
      withTopic { topic =>
        createTopic(topic)
        val settings = consumerSettings[IO]

        val run = KafkaConsumer
          .resource(settings)
          .use { consumer =>
            for {
              _ <- consumer.subscribeTo(topic)
              runStream = consumer.records.compile.drain
              stopStream = consumer.stopConsuming
              _ <- (runStream, IO.sleep(1.second) >> stopStream).parTupled
            } yield succeed
          }

        run.timeout(15.seconds).unsafeRunSync()
      }
    }

    it("should not start new streams after 'stopConsuming' call") {
      withTopic { topic =>
        createTopic(topic)
        val produced = (0 until 10).map(n => n.toString -> n.toString).toVector
        sendRecords(topic, produced)

        val run = KafkaConsumer
          .stream(consumerSettings[IO])
          .subscribeTo(topic)
          .evalTap(_.stopConsuming)
          .evalTap(_ => IO(sendRecords(topic, produced)))
          .records
          .evalTap { _ =>
            IO.raiseError(new RuntimeException("Stream should be empty"))
          }

        run.compile.drain.unsafeRunSync()

        succeed
      }
    }
  }

  describe("KafkaConsumer#partitionsFor") {
    it("should correctly return partitions for topic") {
      withTopic { topic =>
        val partitions = List(0, 1, 2)

        createTopic(topic, partitions = partitions.size)

        val info =
          KafkaConsumer.stream(consumerSettings[IO]).evalMap(_.partitionsFor(topic))

        val res =
          info.compile.lastOrError.unsafeRunSync()

        res.map(_.partition()) should contain theSameElementsAs partitions
        res.map(_.topic()).toSet should contain theSameElementsAs Set(topic)
      }
    }

    it("should fail when timeout is too small") {
      withTopic { topic =>
        val partitions = List(0, 1, 2)

        createTopic(topic, partitions = partitions.size)

        val info =
          KafkaConsumer.stream(consumerSettings[IO]).evalTap(_.partitionsFor(topic, 1.nanos))

        val res =
          info.compile.lastOrError.attempt.unsafeRunSync()

        res.left.toOption match {
          case Some(e) => e shouldBe a[TimeoutException]
          case _ => fail("No exception was raised!")
        }
      }
    }
  }

  describe("KafkaConsumer#commitAsync") {
    it("should commit offsets of messages from the topic to which consumer assigned") {
      commitTest { case (consumer, offsetBatch) =>
        consumer.commitAsync(offsetBatch.offsets.values.head)
      }
    }
  }

  describe("KafkaConsumer#commitSync") {
    it("should commit offsets of messages from the topic to which consumer assigned") {
      commitTest { case (consumer, offsetBatch) =>
        consumer.commitSync(offsetBatch.offsets.values.head)
      }
    }
  }

  describe("KafkaConsumer#metrics") {
    it("should return metrics") {
      withTopic { topic =>
        val partitions = List(0, 1, 2)

        createTopic(topic, partitions = partitions.size)

        val info =
          KafkaConsumer.stream(consumerSettings[IO]).evalMap(_.metrics)

        val res =
          info.take(1).compile.lastOrError.unsafeRunSync()

        assert(res.nonEmpty)
      }
    }
  }

  describe("KafkaConsumer#listTopics") {
    it("should return topics") {
      withTopic { topic =>
        val timeout = 10.seconds

        KafkaConsumer
          .stream(consumerSettings[IO])
          .evalTap { consumer =>
            for {
              _ <- IO(createTopic(topic, partitions = 2))
              _ <- eventually {
                for {
                  topicsAfter <- consumer.listTopics
                  topicsAfterTimeout <- consumer.listTopics(timeout)
                } yield {
                  assert(topicsAfter.keySet == topicsAfterTimeout.keySet)
                  assert(topicsAfter(topic).size == 2)
                }
              }
            } yield ()
          }
          .compile
          .drain
          .unsafeRunSync()
      }
    }
  }

  describe("KafkaConsumer#consumeChunk") {
    it("should process the messages and commit the offsets") {
      withTopic { topic =>
        val produced = (0 until 5).map(n => s"key-$n" -> s"value-$n")
        sendRecords(topic, produced)

        val consumed = for {
          ref <- Ref.of[IO, Vector[(String, String)]](Vector.empty)
          _ <- KafkaConsumer
            .stream(consumerSettings[IO])
            .evalTap(_.assign(topic))
            .evalMap(
              IO.sleep(3.seconds).as(_)
            ) // sleep a bit to trigger potential race condition with _.stream
            .evalMap(
              _.consumeChunk(chunk =>
                chunk
                  .traverse(record => ref.getAndUpdate(_ :+ (record.key -> record.value)))
                  .as(CommitNow)
              )
            )
            .interruptAfter(10.seconds)
            .compile
            .drain
          res <- ref.get
        } yield res

        val res = consumed.unsafeRunSync()

        (res should contain).theSameElementsInOrderAs(produced)

        val topicPartition = new TopicPartition(topic, 0)

        val actuallyCommitted = withKafkaConsumer(defaultConsumerProperties) { consumer =>
          consumer.committed(Set(topicPartition).asJava).asScala.toMap
        }.map { case (k, v) => k -> v.offset() }.toMap

        actuallyCommitted shouldBe Map(topicPartition -> 5L)
      }
    }
  }

  describe("KafkaConsumer#stream") {
    it(
      "should wait for previous generation of streams to finish before starting consuming messages with RebalanceRevokeMode#Graceful"
    ) {
      withTopic { topic =>
        case class RecordedMessage(consumer: String, key: String, value: String)
        createTopic(topic, partitions = 2) // minimal amount of partitions for two consumers
        def recordRange(from: Int, _until: Int) =
          (from until _until).map(n => s"key-$n" -> s"value-$n")

        def produceRange(from: Int, until: Int): IO[Unit] = IO {
          val produced = recordRange(from, until)
          sendRecords(topic, produced)
        }

        val settings = consumerSettings[IO]
          .withGroupId("rebalance-test-group")
          .withRebalanceRevokeMode(RebalanceRevokeMode.Graceful)
          .withAutoOffsetReset(AutoOffsetReset.EarliestOffsetReset)
          .withSessionTimeout(7.seconds)

        val consumed = for {
          secondStreamSubscribed <- Semaphore[IO](0)
          longOperation <- Semaphore[IO](0)
          processingUniqueness <- Ref.of[IO, Map[String, Semaphore[IO]]](Map.empty)
          semaphoreForKey = (key: String) =>
            processingUniqueness.modify { map =>
              map.get(key) match {
                case Some(sem) => (map, sem)
                case None =>
                  val sem = Semaphore[IO](1).unsafeRunSync()
                  (map.updated(key, sem), sem)
              }
            }
          _ <- produceRange(0, 10)
          concurrentProcessingDetected <-
            KafkaConsumer
              .stream(settings)
              .evalTap(_.subscribeTo(topic))
              .flatMap(
                _.stream
                  .evalMap { r =>
                    semaphoreForKey(r.record.key).flatMap(
                      _.permit
                        .use { _ =>
                          if (r.record.key == "key-4") {
                            secondStreamSubscribed.release *> longOperation.acquire *> r.offset.commit
                              .as(
                                RecordedMessage("1", r.record.key, r.record.value)
                              )
                          } else {
                            r.offset.commit
                          }
                        }
                    )
                  }
                  .interruptAfter(5.seconds)
              )
              .compile
              .drain
              .both {
                KafkaConsumer
                  .stream(settings)
                  .evalTap(_ => secondStreamSubscribed.acquire)
                  .evalTap(_.subscribeTo(topic))
                  .evalTap(_ => longOperation.release)
                  .flatMap(c =>
                    // infinite stream
                    c.stream
                      .evalMap { record =>
                        semaphoreForKey(record.record.key).flatMap(_.tryAcquire)
                      }
                      .collectFirst { case false => true }
                  )
                  .compile
                  .lastOrError
                  .timeoutTo(5.seconds, IO.pure(false))
              }
              .map(_._2)
        } yield concurrentProcessingDetected

        val concurrentProcessingDetected = consumed.unsafeRunSync()

        // no single key should be processed concurrently
        concurrentProcessingDetected shouldBe false
      }
    }
  }

  private def commitTest(
    commit: (KafkaConsumer[IO, String, String], CommittableOffsetBatch[IO]) => IO[Unit]
  ): Assertion =
    withTopic { topic =>
      val partitionsAmount = 3
      createTopic(topic, partitions = partitionsAmount)
      val produced = (0 until 100).map(n => s"key-$n" -> s"value->$n")
      sendRecords(topic, produced)

      val partitions = (0 until partitionsAmount).toSet

      val topicPartitions = partitions.map(partition => new TopicPartition(topic, partition))

      val createConsumer = KafkaConsumer.stream(consumerSettings[IO]).subscribeTo(topic)

      val committed = {
        for {
          consumer <- createConsumer
          consumed <- consumer.records
            .take(produced.size.toLong)
            .map(_.offset)
            .fold(CommittableOffsetBatch.empty[IO])(_ updated _)
          _ <- Stream.eval(commit(consumer, consumed))
          committed <- Stream.eval(consumer.committed(topicPartitions))
          committedWithTimeout <- Stream.eval(consumer.committed(topicPartitions, 10.seconds))
        } yield List(consumed.offsets.values.head, committed, committedWithTimeout)
      }.compile.lastOrError.unsafeRunSync()

      val actuallyCommitted = withKafkaConsumer(defaultConsumerProperties) { consumer =>
        consumer.committed(topicPartitions.asJava).asScala.toMap
      }

      assert {
        committed.forall { offsets =>
          offsets.values.toList.foldMap(_.offset) == produced.size.toLong &&
          offsets == actuallyCommitted
        }
      }
    }

  /**
    * Checks that no records are lost when the first consumer realigns
    * its partition groups during a cooperative rebalance. Having four
    * partitions and a max parallelism of two, the first consumer gets
    * groups of two partitions on its own, and groups of one partition
    * when a second consumer shares the partitions.
    *
    * This means groups will be split when the second consumer joins,
    * and merged when it leaves. The first consumer pauses processing
    * until after the rebalance, so that its streams have in-flight
    * records when they are interrupted by the rebalance.
    */
  private def testRealignmentWithInFlightRecords(secondConsumerJoins: Boolean)(
    streams: KafkaConsumer.KafkaConsumerGrouped[IO, String, String] => Stream[
      IO,
      Map[Set[TopicPartition], ConsumerStream]
    ]
  ): Assertion =
    withTopic { topic =>
      createTopic(topic, partitions = 4)
      val produced = (0 until 4000).map(n => s"key-$n" -> s"value->$n")
      val (initial, remaining) = produced.splitAt(4)

      val settings =
        consumerSettings[IO]
          .withGroupId(s"realignment-${UUID.randomUUID()}")
          .withProperties(
            ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG -> classOf[
              CooperativeStickyAssignor
            ].getName
          )
          .withMaxParallelism(2)

      def consume(
        paused: SignallingRef[IO, Boolean],
        assigned: SignallingRef[IO, Set[TopicPartition]],
        receiving: Ref[IO, Set[Set[TopicPartition]]],
        consumed: SignallingRef[IO, Set[String]]
      ): IO[Unit] =
        KafkaConsumer
          .stream(settings)
          .subscribeTo(topic)
          .flatMap { consumer =>
            streams(consumer)
              .flatMap(Stream.iterable(_))
              .map { case (partitions, stream) =>
                stream.evalMap { committable =>
                  receiving.update(_ + partitions) >>
                    paused.waitUntil(!_) >>
                    consumed.update(_ + committable.record.key)
                }
              }
              .parJoinUnbounded
              .concurrently(consumer.assignmentStream.evalMap(as => assigned.set(as.toSet)))
          }
          .compile
          .drain

      def awaitUntil[A](signal: SignallingRef[IO, A])(p: A => Boolean): IO[Unit] =
        signal.waitUntil(p).timeout(30.seconds)

      def awaitReceiving(
        assigned: SignallingRef[IO, Set[TopicPartition]],
        receiving: Ref[IO, Set[Set[TopicPartition]]]
      ): IO[Unit] =
        eventually((assigned.get, receiving.get).flatMapN { (assigned, receiving) =>
          val receivingPartitions = receiving.flatten
          IO(assert(assigned.nonEmpty && assigned.subsetOf(receivingPartitions)))
        }).void

      val consumed =
        Supervisor[IO](await = false).use { supervisor =>
          for {
            paused <- SignallingRef[IO, Boolean](true)
            unpaused <- SignallingRef[IO, Boolean](false)
            assigned1 <- SignallingRef[IO, Set[TopicPartition]](Set.empty)
            assigned2 <- SignallingRef[IO, Set[TopicPartition]](Set.empty)
            receiving1 <- Ref[IO].of(Set.empty[Set[TopicPartition]])
            receiving2 <- Ref[IO].of(Set.empty[Set[TopicPartition]])
            consumed <- SignallingRef[IO, Set[String]](Set.empty)
            startConsumer2 =
              supervisor.supervise(consume(unpaused, assigned2, receiving2, consumed)) <*
                awaitUntil(assigned2)(_.nonEmpty)
            _ <- supervisor.supervise(consume(paused, assigned1, receiving1, consumed))
            _ <- awaitUntil(assigned1)(_.size == 4)
            consumer2 <-
              if (secondConsumerJoins) IO.none
              else (startConsumer2 <* awaitUntil(assigned1)(_.size == 2)).map(_.some)
            _ <- IO(sendRecords(initial.zipWithIndex.map { case ((key, _), partition) =>
              buildRecordFor(topic, partition, key)
            }))
            _ <- awaitReceiving(assigned1, receiving1)
            _ <- IO(sendRecords(topic, remaining))
            _ <- consumer2 match {
              case None => startConsumer2
              case Some(consumer2) => consumer2.cancel >> awaitUntil(assigned1)(_.size == 4)
            }
            _ <- paused.set(false)
            _ <- consumed.waitUntil(_.size == produced.size).timeoutTo(30.seconds, IO.unit)
            consumed <- consumed.get
          } yield consumed
        }

      consumed.unsafeRunSync().size shouldBe produced.size
    }

  private def testAssignedPartitionsProcessedInOrder(
    settings: ConsumerSettings[IO, String, String] => ConsumerSettings[IO, String, String]
  )(
    streams: KafkaConsumer.KafkaConsumerGrouped[IO, String, String] => Stream[
      IO,
      Map[Set[TopicPartition], ConsumerStream]
    ]
  ): Assertion =
    withTopic { topic =>
      createTopic(topic, partitions = 2)
      val produced = (0 until 2000).map(n => s"key-$n" -> s"value->$n")
      produced.grouped(500).foreach(sendRecords(topic, _))

      val consumed =
        for {
          consumed <- SignallingRef[IO, Vector[(Long, TopicPartition, Long)]](Vector.empty)
          _ <- KafkaConsumer
            .stream(settings(consumerSettings[IO].withGroupId(s"ordering-${UUID.randomUUID()}")))
            .evalTap(_.assign(topic))
            .flatMap(streams)
            .zipWithIndex
            .flatMap { case (assignment, index) =>
              Stream
                .iterable(assignment.values)
                .map(_.evalMap { committable =>
                  val record = (index, committable.offset.topicPartition, committable.record.offset)
                  consumed.update(_ :+ record) >> IO.sleep(100.micros)
                })
            }
            .parJoinUnbounded
            .interruptWhen(consumed.map(_.size >= produced.size))
            .interruptAfter(30.seconds)
            .compile
            .drain
          consumed <- consumed.get
        } yield consumed

      val records = consumed.unsafeRunSync()
      records.size shouldBe produced.size
      records.groupBy { case (_, partition, _) => partition }.values.foreach { records =>
        records.map { case (stream, _, _) => stream }.distinct should have size 1
        records.map { case (_, _, offset) => offset } shouldBe sorted
      }
      succeed
    }

  def buildRecordFor(topic: String, partition: Int, key: String) =
    ProducerRecord(topic, key, key).withPartition(partition)

  case class ConsumerRunningState(
    assignments: SignallingRef[IO, Set[Set[TopicPartition]]],
    records: SignallingRef[IO, List[CommittableConsumerRecord[IO, String, String]]],
    stopSignal: SignallingRef[IO, Boolean],
    consumerOutcome: IO[OutcomeIO[Unit]]
  )

  def consumeUsing(
    topic: String,
    settings: ConsumerSettings[IO, String, String]
  ): Resource[IO, ConsumerRunningState] = {
    for {
      assignments <- SignallingRef[IO, Set[Set[TopicPartition]]](Set.empty).toResource
      records <- SignallingRef[IO, List[CommittableConsumerRecord[IO, String, String]]](Nil).toResource
      signal <- SignallingRef[IO, Boolean](false).toResource
      consumer <- KafkaConsumer.resource(settings)
      _ <- consumer.subscribeTo(topic).toResource
      fiber <- consumer.groupedPartitionsMapStream
        .evalTap(assignment => assignments.set(assignment.keySet))
        .map(_.values.toList)
        .flatMap(Stream.emits)
        .parJoinUnbounded
        .evalTap(read => records.update(_ :+ read))
        .interruptWhen(signal)
        .compile
        .drain
        .background
    } yield ConsumerRunningState(assignments, records, signal, fiber)
  }

}
