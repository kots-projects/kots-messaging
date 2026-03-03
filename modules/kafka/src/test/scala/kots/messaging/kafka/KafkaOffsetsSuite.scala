package kots.messaging.kafka

import munit.FunSuite

final class KafkaOffsetsSuite extends FunSuite {

  import KafkaBroker.Offsets

  test("nothing taken has no commit position") {
    assertEquals(Offsets.empty.position, None)
  }

  test("a position is held at the oldest unsettled offset") {
    val offsets = Offsets.empty.taken(5).taken(6).taken(7).settle(6).settle(7)
    assertEquals(offsets.position, Some(5L))
  }

  test("a position moves past the highest settled offset once nothing is held") {
    val offsets = Offsets.empty.taken(5).taken(6).settle(6).settle(5)
    assertEquals(offsets.position, Some(7L))
  }
}
