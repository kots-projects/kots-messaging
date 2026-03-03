package kots.messaging.jms

import munit.FunSuite
import org.apache.activemq.command.{ActiveMQMapMessage, ActiveMQTextMessage}

import java.nio.charset.StandardCharsets.UTF_8

final class JmsBodySuite extends FunSuite {

  test("a text message from another client reads as its bytes") {
    val message = new ActiveMQTextMessage()
    message.setText("привет")
    assertEquals(new String(JmsBroker.payloadOf(message), UTF_8), "привет")
  }

  test("a text message with no text reads as no bytes") {
    assertEquals(JmsBroker.payloadOf(new ActiveMQTextMessage()).toList, Nil)
  }

  test("a body of an unsupported kind fails rather than reading as empty") {
    intercept[IllegalArgumentException](JmsBroker.payloadOf(new ActiveMQMapMessage()))
  }
}
