package kots.messaging.amqp

import munit.FunSuite

import java.nio.charset.StandardCharsets.UTF_8

final class AmqpIdentitySuite extends FunSuite {

  private def body(text: String): Array[Byte] = text.getBytes(UTF_8)

  test("a message that carries an id keeps it") {
    assertEquals(AmqpBroker.identityOf(Some("m-1"), body("x"), Map.empty), "m-1")
  }

  test("a message with no id gets one that is the same every time it is read") {
    val first = AmqpBroker.identityOf(None, body("x"), Map("a" -> "1"))
    val again = AmqpBroker.identityOf(None, body("x"), Map("a" -> "1"))
    assertEquals(first, again)
  }

  test("different messages get different ids") {
    val one = AmqpBroker.identityOf(None, body("x"), Map.empty)
    assertNotEquals(one, AmqpBroker.identityOf(None, body("y"), Map.empty))
    assertNotEquals(one, AmqpBroker.identityOf(None, body("x"), Map("a" -> "1")))
  }

  test("the order of the headers does not change the id") {
    val one = AmqpBroker.identityOf(None, body("x"), Map("a" -> "1", "b" -> "2"))
    val other = AmqpBroker.identityOf(None, body("x"), Map("b" -> "2", "a" -> "1"))
    assertEquals(one, other)
  }

  test("the attempt a message is on does not change its id") {
    val first = AmqpBroker.identityOf(None, body("x"), Map(AmqpBroker.attemptHeader -> "1"))
    val later = AmqpBroker.identityOf(None, body("x"), Map(AmqpBroker.attemptHeader -> "3"))
    assertEquals(first, later)
  }

  test("an id derived from content is not a delivery tag") {
    assert(!AmqpBroker.identityOf(None, body("x"), Map.empty).forall(_.isDigit))
  }
}
