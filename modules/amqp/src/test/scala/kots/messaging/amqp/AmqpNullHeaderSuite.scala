package kots.messaging.amqp

import kots.messaging.Header
import munit.FunSuite

/** A null inside a list header keeps its place, as a peer's limit pair needs. */
final class AmqpNullHeaderSuite extends FunSuite {

  test("a null in a list reads as absent, keeps its position and prints as null") {
    val read = AmqpBroker.fromWire(java.util.Arrays.asList[AnyRef](null, java.lang.Integer.valueOf(30)))
    assertEquals(read, Header.Items(List(Header.Absent, Header.Whole(30L))))
    assertEquals(read.printed, "[null,30]")
  }

  test("an absent item goes back on the wire as null") {
    val wire = AmqpBroker.toWire(Header.Items(List(Header.Absent, Header.Whole(30L))))
    assertEquals(wire, java.util.Arrays.asList[AnyRef](null, java.lang.Long.valueOf(30L)))
  }
}
