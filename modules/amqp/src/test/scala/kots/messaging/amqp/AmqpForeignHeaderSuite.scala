package kots.messaging.amqp

import cats.effect.IO
import cats.syntax.all._
import com.rabbitmq.client.AMQP
import kots.messaging._
import munit.CatsEffectSuite

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

/** Producers this library did not write send headers it did not choose. */
final class AmqpForeignHeaderSuite extends AmqpSuite {

  test("a header with no value is read as absent rather than crashing") {
    val destination = AmqpTestSupport.queue("foreign-headers")
    AmqpTestSupport.broker().use { broker =>
      broker.consumer(destination, AmqpTestSupport.settingsWithoutBackoff).use { consumer =>
        for {
          _ <- publishRaw(
            destination,
            Map[String, AnyRef](
              "task" -> "proj.foreign.add",
              "eta" -> null,
              "expires" -> null,
              "group" -> null,
              "retries" -> Integer.valueOf(0),
            ),
          )
          arrived <- CapabilityChecks.receiveWithin(consumer, 30.seconds)
          _ <- arrived.traverse_(_.ack)
        } yield {
          val headers = arrived.map(_.envelope.message.headers).getOrElse(Map.empty)
          assertEquals(headers.get("task"), Some("proj.foreign.add"))
          assertEquals(headers.get("retries"), Some("0"))
          assertEquals(headers.get("eta"), None, "a null-valued header should read as absent")
          assertEquals(headers.contains("expires"), false)
          assertEquals(headers.contains("group"), false)
        }
      }
    }
  }

  /** Publishes with the client directly, because this library's own producer
    * cannot express a header with no value. */
  private def publishRaw(destination: Destination, headers: Map[String, AnyRef]): IO[Unit] =
    IO.blocking {
      val factory = new com.rabbitmq.client.ConnectionFactory()
      factory.setUri(AmqpTestSupport.uri)
      val connection = factory.newConnection()
      try {
        val channel = connection.createChannel()
        channel.queueDeclare(destination.name, true, false, false, null)
        val properties = new AMQP.BasicProperties.Builder()
          .headers(headers.asJava)
          .contentType("application/json")
          .deliveryMode(2)
          .build()
        channel.basicPublish("", destination.name, properties, "[[1,2],{},{}]".getBytes("UTF-8"))
        channel.close()
      } finally connection.close()
    }
}
