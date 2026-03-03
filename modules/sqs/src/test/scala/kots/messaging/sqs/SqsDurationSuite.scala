package kots.messaging.sqs

import munit.FunSuite

import scala.concurrent.duration._

final class SqsDurationSuite extends FunSuite {

  test("a duration under a second is rounded up, never sent as zero") {
    assertEquals(SqsBroker.wholeSeconds(500.millis), 1)
    assertEquals(SqsBroker.wholeSeconds(1.millis), 1)
  }

  test("a whole number of seconds is kept") {
    assertEquals(SqsBroker.wholeSeconds(30.seconds), 30)
    assertEquals(SqsBroker.wholeSeconds(1500.millis), 2)
  }

  test("zero stays zero and a negative duration is zero") {
    assertEquals(SqsBroker.wholeSeconds(Duration.Zero), 0)
    assertEquals(SqsBroker.wholeSeconds((-3).seconds), 0)
  }

  test("a duration beyond the integer range is capped") {
    assertEquals(SqsBroker.wholeSeconds(Int.MaxValue.toLong.seconds * 4), Int.MaxValue)
  }
}
