package kots.messaging

import munit.FunSuite

import scala.concurrent.duration._

final class ConsumerSettingsSuite extends FunSuite {

  test("a non-positive lease is raised to a positive one") {
    assert(ConsumerSettings.default.withLease(Duration.Zero).lease > Duration.Zero)
    assert(ConsumerSettings.default.withLease((-5).seconds).lease > Duration.Zero)
  }

  test("a positive lease is kept") {
    assertEquals(ConsumerSettings.default.withLease(7.seconds).lease, 7.seconds)
  }
}
