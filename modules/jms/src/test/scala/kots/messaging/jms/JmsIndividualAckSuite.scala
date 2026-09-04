package kots.messaging.jms

import cats.syntax.all._
import kots.messaging._
import munit.CatsEffectSuite

import scala.concurrent.duration._

final class JmsIndividualAckSuite extends CatsEffectSuite {

  override def munitIOTimeout: Duration = 120.seconds

  test("acknowledging the third of three leaves the first two held and then redelivered") {
    val destination = JmsTestSupport.queue("individual-ack")
    JmsTestSupport.broker(JmsTestSupport.activeMqFactory, JmsTestSupport.activeMqSettings).use { broker =>
      for {
        held <- (broker.producer(destination), broker.consumer(destination, JmsTestSupport.settingsWithoutBackoff)).tupled.use {
          case (producer, consumer) =>
            for {
              _ <- List("one", "two", "three").traverse_(body => producer.send(Message.of(body)))
              batch <- CapabilityChecks.batchWithin(consumer, 3, 30.seconds)
              _ <- batch.find(_.envelope.message.payload == "three").traverse_(_.ack)
              meanwhile <- CapabilityChecks.noneWithin(consumer, 1.second)
            } yield (batch.size, meanwhile.map(_.envelope.message.payload))
        }
        again <- broker.consumer(destination, JmsTestSupport.settingsWithoutBackoff).use { consumer =>
          CapabilityChecks.batchWithin(consumer, 2, 30.seconds).flatTap(_.traverse_(_.ack))
        }
      } yield {
        assertEquals(held, (3, None))
        assertEquals(again.map(_.envelope.message.payload).sorted, List("one", "two"))
      }
    }
  }
}
