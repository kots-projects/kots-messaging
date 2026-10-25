package kots.messaging.jms

import cats.effect.IO
import jakarta.jms.{MapMessage, Session}
import munit.CatsEffectSuite

import scala.concurrent.duration._

/** A message whose body is no bytes or text is parked, not thrown. */
final class JmsForeignBodySuite extends CatsEffectSuite {

  override def munitIOTimeout: Duration = 120.seconds

  private def raw[A](use: Session => A): IO[A] =
    IO.blocking {
      val connection = JmsTestSupport.activeMqFactory.createConnection()
      try {
        connection.start()
        val session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE)
        use(session)
      } finally connection.close()
    }

  test("a map message is parked on the dead letter destination and the consumer goes on") {
    val queue = JmsTestSupport.queue("foreign")
    val parked = JmsTestSupport.queue("foreign-parked")
    val settings = JmsTestSupport.settingsWithoutBackoff.withDeadLetter(parked)
    for {
      _ <- raw { session =>
        val sender = session.createProducer(session.createQueue(queue.name))
        val map = session.createMapMessage()
        map.setString("kind", "map")
        sender.send(map)
        sender.send(session.createTextMessage("after"))
      }
      bodies <- JmsTestSupport.broker(JmsTestSupport.activeMqFactory, JmsTestSupport.activeMqSettings).use { broker =>
        broker.consumer(queue, settings).use { consumer =>
          def until(tries: Int): IO[List[String]] =
            consumer.receive.flatMap {
              case Some(delivery)       => delivery.ack.as(List(delivery.envelope.message.payload))
              case None if tries > 1    => until(tries - 1)
              case None                 => IO.pure(Nil)
            }
          until(30)
        }
      }
      moved <- raw { session =>
        val reader = session.createConsumer(session.createQueue(parked.name))
        Option(reader.receive(5000)).collect { case map: MapMessage => map.getString("kind") }
      }
    } yield {
      assertEquals(bodies, List("after"))
      assertEquals(moved, Some("map"))
    }
  }

}
