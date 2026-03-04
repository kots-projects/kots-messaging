package kots.messaging.amqp

import cats.syntax.all._
import kots.messaging._

import scala.concurrent.duration._

final class AmqpDeadLetterSuite extends AmqpSuite {

  test("a spent message is routed by the broker's dead-letter exchange") {
    val source = queue("poison")
    val parked = queue("poison-dead")
    val spent = AmqpTestSupport.settingsWithoutBackoff.withMaxAttempts(1).withDeadLetter(parked)
    AmqpTestSupport.broker().use { broker =>
      (
        broker.consumer(source, spent),
        broker.consumer(parked, AmqpTestSupport.settingsWithoutBackoff),
        broker.producer(source),
      ).tupled.use { case (consumer, dead, producer) =>
        for {
          _ <- producer.send(Message.of("poison"))
          first <- CapabilityChecks.receiveWithin(consumer, 30.seconds)
          _ <- first.traverse_(_.reject)
          parkedMessage <- CapabilityChecks.receiveWithin(dead, 30.seconds)
          _ <- parkedMessage.traverse_(_.ack)
          again <- CapabilityChecks.receiveWithin(consumer, 3.seconds)
        } yield {
          assertEquals(parkedMessage.map(_.envelope.message.payload), Some("poison"))
          assertEquals(parkedMessage.map(_.envelope.attempt), Some(1))
          assertEquals(again.map(_.envelope.message.payload), None)
        }
      }
    }
  }

  test("a message within its budget is republished with a higher attempt") {
    val source = queue("retry")
    AmqpTestSupport.broker().use { broker =>
      (
        broker.consumer(source, AmqpTestSupport.settingsWithoutBackoff),
        broker.producer(source),
      ).tupled.use { case (consumer, producer) =>
        for {
          _ <- producer.send(Message.of("body"))
          first <- CapabilityChecks.receiveWithin(consumer, 30.seconds)
          _ <- first.traverse_(_.reject)
          second <- CapabilityChecks.receiveWithin(consumer, 30.seconds)
          _ <- second.traverse_(_.ack)
        } yield {
          assertEquals(first.map(_.envelope.attempt), Some(1))
          assertEquals(second.map(_.envelope.attempt), Some(2))
        }
      }
    }
  }
}

final class AmqpDeclaredDeadLetterSuite extends AmqpSuite {

  test("a destination declared through the admin port can be consumed with a dead-letter") {
    val source = queue("declared")
    val parked = queue("declared-dead")
    val spent = AmqpTestSupport.settingsWithoutBackoff.withMaxAttempts(1).withDeadLetter(parked)
    AmqpTestSupport.broker().use { broker =>
      for {
        _ <- broker.admin.declare(source)
        outcome <- (
          broker.consumer(source, spent),
          broker.consumer(parked, AmqpTestSupport.settingsWithoutBackoff),
          broker.producer(source),
        ).tupled.use { case (consumer, dead, producer) =>
          for {
            _ <- producer.send(Message.of("poison"))
            first <- CapabilityChecks.receiveWithin(consumer, 30.seconds)
            _ <- first.traverse_(_.reject)
            parkedMessage <- CapabilityChecks.receiveWithin(dead, 30.seconds)
            _ <- parkedMessage.traverse_(_.ack)
          } yield parkedMessage.map(_.envelope.message.payload)
        }
      } yield assertEquals(outcome, Some("poison"))
    }
  }
}

final class AmqpExchangeSuite extends AmqpSuite {

  test("a message published through a named exchange reaches the queue bound to it") {
    val bound = queue("through-exchange")
    val exchange = s"ex-${bound.name}"
    val key = s"key-${bound.name}"
    val through = Destination.on(exchange, key).fold(error => throw error, identity)
    AmqpTestSupport.broker().use { broker =>
      for {
        _ <- broker.admin.declare(bound)
        _ <- AmqpTestSupport.bind(exchange, key, bound.name)
        received <- (
          broker.producer(through),
          broker.consumer(bound, AmqpTestSupport.settingsWithoutBackoff),
        ).tupled.use { case (producer, consumer) =>
          for {
            _ <- producer.send(Message.of("via exchange"))
            arrived <- CapabilityChecks.receiveWithin(consumer, 30.seconds)
            _ <- arrived.traverse_(_.ack)
          } yield arrived.map(_.envelope.message.payload)
        }
      } yield assertEquals(received, Some("via exchange"))
    }
  }
}
