package kots.messaging

import cats.effect.IO
import cats.syntax.all._
import munit.CatsEffectSuite

import scala.concurrent.duration._

final class MeteredSuite extends CatsEffectSuite {

  private val destination = Names.destination("metered")

  private def probed(
    f: (Producer[IO, String], Consumer[IO, String], MetricsProbe) => IO[Unit],
  ): IO[Unit] =
    for {
      probe <- MetricsProbe.create
      broker <- StubBroker.create[IO, String](Capabilities.none)
      _ <- (
        broker.producer(destination),
        broker.consumer(destination, ConsumerSettings.default.withBackoff(Backoff.none)),
      ).tupled.use { case (producer, consumer) =>
        f(Metered.producer(producer, probe), Metered.consumer(consumer, probe), probe)
      }
    } yield ()

  test("a publish is counted and timed") {
    probed { (producer, _, probe) =>
      for {
        _ <- producer.send(Message.of("body"))
        counts <- probe.counts
      } yield {
        assertEquals(counts.published, 1)
        assertEquals(counts.publishLatencies.size, 1)
      }
    }
  }

  test("a receive is counted and timed, and acknowledging is measured") {
    probed { (producer, consumer, probe) =>
      for {
        _ <- producer.send(Message.of("body"))
        delivery <- consumer.receive
        _ <- delivery.traverse_(_.ack)
        counts <- probe.counts
      } yield {
        assertEquals(counts.received, 1)
        assertEquals(counts.redelivered, 0)
        assertEquals(counts.acknowledged, 1)
        assertEquals(counts.receiveLatencies.size, 1)
        assertEquals(counts.timesToAck.size, 1)
      }
    }
  }

  test("a redelivery is counted apart from a first delivery") {
    probed { (producer, consumer, probe) =>
      for {
        _ <- producer.send(Message.of("body"))
        first <- consumer.receive
        _ <- first.traverse_(_.reject)
        second <- consumer.receive
        _ <- second.traverse_(_.ack)
        counts <- probe.counts
      } yield {
        assertEquals(counts.received, 2)
        assertEquals(counts.redelivered, 1)
        assertEquals(counts.rejected, 1)
      }
    }
  }

  test("a release and a dead letter are counted apart from a rejection") {
    probed { (producer, consumer, probe) =>
      for {
        _ <- producer.send(Message.of("one"))
        _ <- producer.send(Message.of("two"))
        first <- consumer.receive
        _ <- first.traverse_(_.release)
        second <- consumer.receive
        _ <- second.traverse_(_.deadLetter)
        counts <- probe.counts
      } yield {
        assertEquals(counts.released, 1)
        assertEquals(counts.deadLettered, 1)
        assertEquals(counts.rejected, 0)
      }
    }
  }

  test("an empty receive is timed but counts no message") {
    probed { (_, consumer, probe) =>
      for {
        _ <- consumer.receive
        counts <- probe.counts
      } yield {
        assertEquals(counts.received, 0)
        assertEquals(counts.receiveLatencies.size, 1)
      }
    }
  }

  test("the no-op sink discards every signal") {
    val metrics = MqMetrics.noop[IO]
    val signals = List(
      metrics.published,
      metrics.received,
      metrics.redelivered,
      metrics.acknowledged,
      metrics.rejected,
      metrics.released,
      metrics.deadLettered,
      metrics.publishLatency(1.second),
      metrics.receiveLatency(1.second),
      metrics.timeToAck(1.second),
    )
    signals.sequence_.map(unit => assertEquals(unit, ()))
  }
}

final class MeteredBatchSuite extends CatsEffectSuite {

  private val destination = Names.destination("metered-batch")

  test("acknowledging ten deliveries through a metered consumer is one call") {
    for {
      probe <- MetricsProbe.create
      broker <- StubBroker.create[IO, String](Capabilities.none)
      outcome <- (
        broker.producer(destination),
        broker.consumer(destination, ConsumerSettings.default),
      ).tupled.use { case (producer, consumer) =>
        val metered = Metered.consumer(consumer, probe)
        for {
          _ <- (1 to 10).toList.traverse_(n => producer.send(Message.of(n.toString)))
          batch <- metered.receiveBatch(10)
          _ <- metered.ackAll(batch)
          calls <- broker.calls
          counts <- probe.counts
        } yield (batch.map(_.envelope.id), calls, counts.acknowledged)
      }
    } yield {
      val (ids, calls, acknowledged) = outcome
      assertEquals(calls, List(StubBroker.Call.AckAll(ids)))
      assertEquals(acknowledged, 10)
    }
  }

  test("extending ten deliveries through a metered consumer is one call") {
    for {
      probe <- MetricsProbe.create
      broker <- StubBroker.create[IO, String](Capabilities.none)
      outcome <- (
        broker.producer(destination),
        broker.consumer(destination, ConsumerSettings.default),
      ).tupled.use { case (producer, consumer) =>
        val metered = Metered.consumer(consumer, probe)
        for {
          _ <- (1 to 10).toList.traverse_(n => producer.send(Message.of(n.toString)))
          batch <- metered.receiveBatch(10)
          _ <- metered.extendAll(batch, 5.seconds)
          calls <- broker.calls
        } yield (batch.map(_.envelope.id), calls)
      }
    } yield assertEquals(outcome._2, List(StubBroker.Call.ExtendAll(outcome._1, 5.seconds)))
  }
}

final class MeteredBulkSettleSuite extends CatsEffectSuite {

  private val destination = Names.destination("metered-bulk");

  private def held(
    f: (
      StubBroker.Recording[IO, String],
      Consumer[IO, String],
      MetricsProbe,
      List[Delivery[IO, String]],
    ) => IO[Unit],
  ): IO[Unit] =
    for {
      probe <- MetricsProbe.create
      broker <- StubBroker.create[IO, String](Capabilities.none)
      _ <- (
        broker.producer(destination),
        broker.consumer(destination, ConsumerSettings.default),
      ).tupled.use { case (producer, consumer) =>
        val metered = Metered.consumer(consumer, probe)
        for {
          _ <- (1 to 10).toList.traverse_(n => producer.send(Message.of(n.toString)))
          batch <- metered.receiveBatch(10)
          _ <- f(broker, metered, probe, batch)
        } yield ()
      }
    } yield ()

  test("rejecting ten deliveries through a metered consumer is one call") {
    held { (broker, metered, probe, batch) =>
      for {
        _ <- metered.rejectAll(batch)
        calls <- broker.calls
        counts <- probe.counts
      } yield {
        assertEquals(calls, List(StubBroker.Call.RejectAll(batch.map(_.envelope.id))))
        assertEquals(counts.rejected, 10)
      }
    }
  }

  test("releasing ten deliveries through a metered consumer is one call") {
    held { (broker, metered, probe, batch) =>
      for {
        _ <- metered.releaseAll(batch)
        calls <- broker.calls
        counts <- probe.counts
      } yield {
        assertEquals(calls, List(StubBroker.Call.ReleaseAll(batch.map(_.envelope.id))))
        assertEquals(counts.released, 10)
      }
    }
  }
}
