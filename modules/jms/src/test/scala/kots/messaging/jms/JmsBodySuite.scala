package kots.messaging.jms

import munit.FunSuite
import org.apache.activemq.command.{ActiveMQMapMessage, ActiveMQTextMessage}

import java.nio.charset.StandardCharsets.UTF_8

final class JmsBodySuite extends FunSuite {

  test("a text message from another client reads as its bytes") {
    val message = new ActiveMQTextMessage()
    message.setText("привет")
    assertEquals(JmsBroker.payloadOf(message).map(new String(_, UTF_8)), Right("привет"))
  }

  test("a text message with no text reads as no bytes") {
    assertEquals(JmsBroker.payloadOf(new ActiveMQTextMessage()).map(_.toList), Right(Nil))
  }

  test("a body of an unsupported kind is refused rather than read as empty") {
    assertEquals(JmsBroker.payloadOf(new ActiveMQMapMessage()), Left("ActiveMQMapMessage"))
  }
}
