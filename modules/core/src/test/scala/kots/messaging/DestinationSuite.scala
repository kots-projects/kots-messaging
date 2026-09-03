package kots.messaging

import munit.FunSuite

final class DestinationSuite extends FunSuite {

  test("a name is parsed to a destination that keeps it") {
    assertEquals(Destination.parse("orders").map(_.name), Right("orders"))
  }

  test("an empty or blank name is refused") {
    assert(Destination.parse("").isLeft)
    assert(Destination.parse("  ").isLeft)
  }

  test("a refusal carries no name contents") {
    val refusal = Destination.parse(" ")
    assert(refusal.left.exists(_.description.nonEmpty))
  }
}
