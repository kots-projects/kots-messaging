package kots.messaging.interop

import cats.arrow.FunctionK
import cats.effect.IO
import cats.syntax.all._
import kots.messaging._
import munit.CatsEffectSuite

final class InteropBatchSuite extends CatsEffectSuite {

  private val destination = Names.destination("mapped-batch")

  test("acknowledging ten deliveries through a mapped consumer is one call") {
    for {
      broker <- StubBroker.create[IO, String](Capabilities.none)
      outcome <- (
        broker.producer(destination),
        broker.consumer(destination, ConsumerSettings.default),
      ).tupled.use { case (producer, consumer) =>
        val mapped = MqInterop.consumerK(consumer)(FunctionK.id[IO])
        for {
          _ <- (1 to 10).toList.traverse_(n => producer.send(Message.of(n.toString)))
          batch <- mapped.receiveBatch(10)
          _ <- mapped.ackAll(batch)
          calls <- broker.calls
        } yield (batch.map(_.envelope.id), calls)
      }
    } yield assertEquals(outcome._2, List(StubBroker.Call.AckAll(outcome._1)))
  }
}

final class InteropBulkSettleSuite extends CatsEffectSuite {

  private val destination = Names.destination("mapped-bulk");

  test("rejecting and releasing through a mapped consumer is one call each") {
    for {
      broker <- StubBroker.create[IO, String](Capabilities.none)
      outcome <- (
        broker.producer(destination),
        broker.consumer(destination, ConsumerSettings.default),
      ).tupled.use { case (producer, consumer) =>
        val mapped = MqInterop.consumerK(consumer)(FunctionK.id[IO])
        for {
          _ <- (1 to 4).toList.traverse_(n => producer.send(Message.of(n.toString)))
          batch <- mapped.receiveBatch(4)
          _ <- mapped.rejectAll(batch)
          again <- mapped.receiveBatch(4)
          _ <- mapped.releaseAll(again)
          calls <- broker.calls
        } yield (batch.map(_.envelope.id), calls)
      }
    } yield {
      val (ids, calls) = outcome
      assertEquals(calls, List(StubBroker.Call.RejectAll(ids), StubBroker.Call.ReleaseAll(ids)))
    }
  }
}
