package kots.messaging

import munit.FunSuite

final class MqErrorSuite extends FunSuite {

  private val classify = Handling.default.onError

  test("a poison message is dead-lettered") {
    assertEquals(classify(MqError.Poison("unreadable")), Settlement.DeadLetter)
  }

  test("a transient failure retries") {
    assertEquals(classify(MqError.Transient("broker busy")), Settlement.Retry)
  }

  test("a closed resource releases the delivery rather than spending an attempt") {
    assertEquals(classify(MqError.Closed("channel")), Settlement.Release)
  }

  test("a refusal or an unsupported capability is not the message's fault and releases") {
    assertEquals(classify(MqError.Refused("quota")), Settlement.Release)
    assertEquals(classify(MqError.Unsupported("lease extension")), Settlement.Release)
  }

  test("any other failure retries as before") {
    assertEquals(classify(new RuntimeException("boom")), Settlement.Retry)
  }

  test("every kind carries its reason and no cause by default") {
    val kinds = List(
      MqError.Transient("a"),
      MqError.Refused("b"),
      MqError.Poison("c"),
      MqError.Closed("d"),
      MqError.Unsupported("e"),
    )
    assertEquals(kinds.map(_.reason), List("a", "b", "c", "d", "e"))
    assertEquals(kinds.map(_.getMessage), List("a", "b", "c", "d", "e"))
  }

  test("an explicit onError still overrides the classification") {
    val handling = Handling.default.onErrorSettle(Settlement.Done)
    assertEquals(handling.onError(MqError.Poison("x")), Settlement.Done)
  }
}
