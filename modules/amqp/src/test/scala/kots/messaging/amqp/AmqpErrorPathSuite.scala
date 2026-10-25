package kots.messaging.amqp

import cats.syntax.all._
import kots.messaging._

import scala.concurrent.duration._

final class AmqpErrorPathSuite extends AmqpSuite {

  test("bad credentials are a refusal") {
    val wrong = AmqpTestSupport.uri.replace("guest:guest", "nobody:wrong")
    AmqpTestSupport
      .broker(AmqpSettings.local(wrong))
      .use(_ => cats.effect.IO.unit)
      .attempt
      .map(result => assert(result.left.exists(_.isInstanceOf[MqError.Refused]), result.toString))
  }

  test("an unreachable broker is a hiccup") {
    AmqpTestSupport
      .broker(AmqpSettings.local("amqp://guest:guest@127.0.0.1:1"))
      .use(_ => cats.effect.IO.unit)
      .attempt
      .map(result => assert(result.left.exists(_.isInstanceOf[MqError.Transient]), result.toString))
  }

  test("publishing to a deleted destination is a refusal") {
    val gone = queue("deleted")
    AmqpTestSupport.broker().use { broker =>
      for {
        _ <- broker.admin.declare(gone)
        _ <- broker.admin.delete(gone)
        result <- broker.producer(gone).use(_.send(Message.of("body"))).attempt
      } yield assert(result.left.exists(_.isInstanceOf[MqError.Refused]), result.toString)
    }
  }

  test("deleting a queue under a live consumer makes the consumer fail with a closed error") {
    val doomed = queue("deleted-under")
    AmqpTestSupport.broker().use { broker =>
      broker.consumer(doomed, AmqpTestSupport.settingsWithoutBackoff).use { consumer =>
        for {
          _ <- broker.admin.delete(doomed)
          result <- CapabilityChecks.failsWithin(consumer, 30.seconds)
        } yield assert(result.exists(_.isInstanceOf[MqError.Closed]), result.toString)
      }
    }
  }

  test("settling twice raises a refusal and the channel survives") {
    val source = queue("settle-twice")
    AmqpTestSupport.broker().use { broker =>
      (broker.consumer(source, AmqpTestSupport.settingsWithoutBackoff), broker.producer(source)).tupled.use {
        case (consumer, producer) =>
          for {
            _ <- producer.send(Message.of("one"))
            _ <- producer.send(Message.of("two"))
            first <- CapabilityChecks.receiveWithin(consumer, 30.seconds)
            _ <- first.traverse_(_.ack)
            again <- first.traverse(_.ack.attempt)
            next <- CapabilityChecks.receiveWithin(consumer, 30.seconds)
            _ <- next.traverse_(_.ack)
          } yield {
            assert(again.exists(_.left.exists(_.isInstanceOf[MqError.Refused])), again.toString)
            assertEquals(next.map(_.envelope.message.payload), Some("two"))
          }
      }
    }
  }
}
