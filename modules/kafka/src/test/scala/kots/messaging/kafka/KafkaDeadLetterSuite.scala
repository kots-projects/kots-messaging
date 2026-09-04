package kots.messaging.kafka

import cats.effect.IO
import cats.syntax.all._
import kots.messaging._
import munit.CatsEffectSuite

import scala.concurrent.duration._

final class KafkaDeadLetterSuite extends CatsEffectSuite {

  override def munitIOTimeout: Duration = 120.seconds

  test("a poisoned record reaches the dead-letter topic once and leaves its own") {
    val destination = KafkaTestSupport.topic("poison")
    val parked = KafkaTestSupport.topic("poison-dead")
    val spent = KafkaTestSupport.settingsWithoutBackoff.withMaxAttempts(1).withDeadLetter(parked)
    KafkaTestSupport.broker("poison").use { broker =>
      (
        broker.producer(destination),
        broker.consumer(destination, spent),
        broker.consumer(parked, KafkaTestSupport.settingsWithoutBackoff),
      ).tupled.use { case (producer, consumer, dead) =>
        for {
          _ <- producer.send(Message.of("poison"))
          first <- CapabilityChecks.receiveWithin(consumer, 30.seconds)
          _ <- first.traverse_(_.reject)
          parkedMessage <- CapabilityChecks.receiveWithin(dead, 30.seconds)
          _ <- parkedMessage.traverse_(_.ack)
          again <- CapabilityChecks.receiveWithin(consumer, 5.seconds)
          twice <- CapabilityChecks.receiveWithin(dead, 5.seconds)
        } yield {
          assertEquals(parkedMessage.map(_.envelope.message.payload), Some("poison"))
          assertEquals(again.map(_.envelope.message.payload), None)
          assertEquals(twice.map(_.envelope.message.payload), None)
        }
      }
    }
  }

  test("a rejected record within its budget is republished with a higher attempt") {
    val destination = KafkaTestSupport.topic("retry")
    KafkaTestSupport.broker("retry").use { broker =>
      (
        broker.producer(destination),
        broker.consumer(destination, KafkaTestSupport.settingsWithoutBackoff),
      ).tupled.use { case (producer, consumer) =>
        for {
          _ <- producer.send(Message.of("body"))
          first <- CapabilityChecks.receiveWithin(consumer, 30.seconds)
          _ <- first.traverse_(_.reject)
          second <- CapabilityChecks.receiveWithin(consumer, 30.seconds)
          _ <- second.traverse_(_.ack)
        } yield {
          assertEquals(first.map(_.envelope.attempt), Some(1))
          assertEquals(second.map(_.envelope.attempt), Some(2))
          assertEquals(second.map(_.envelope.message.payload), Some("body"))
        }
      }
    }
  }
}

final class KafkaBackoffSuite extends CatsEffectSuite {

  override def munitIOTimeout: Duration = 120.seconds

  test("a rejection returns at once and the message is due again after the backoff") {
    val source = KafkaTestSupport.topic("backoff")
    val spaced = ConsumerSettings.default.withBackoff(Backoff(2.seconds, 1.0, 2.seconds, 0.0))
    KafkaTestSupport.broker("backoff").use { broker =>
      (broker.consumer(source, spaced), broker.producer(source)).tupled.use { case (consumer, producer) =>
        for {
          _ <- producer.send(Message.of("body"))
          first <- CapabilityChecks.receiveWithin(consumer, 60.seconds)
          started <- IO.monotonic
          _ <- first.traverse_(_.reject)
          returned <- IO.monotonic
          early <- CapabilityChecks.noneWithin(consumer, 500.millis)
          later <- CapabilityChecks.receiveWithin(consumer, 60.seconds)
          _ <- later.traverse_(_.ack)
        } yield {
          assert(returned - started < 1.second, s"the rejection held the caller for ${returned - started}")
          assertEquals(early.map(_.envelope.message.payload), None)
          assertEquals(later.map(_.envelope.attempt), Some(2))
        }
      }
    }
  }
}
