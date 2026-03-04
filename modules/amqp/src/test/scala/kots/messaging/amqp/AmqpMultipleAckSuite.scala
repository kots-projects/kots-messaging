package kots.messaging.amqp

import munit.FunSuite

final class AmqpMultipleAckSuite extends FunSuite {

  test("a batch that is every held delivery up to its highest tag is one multiple ack") {
    assertEquals(AmqpBroker.multipleAckPoint(Set(1L, 2L, 3L), Set(1L, 2L, 3L)), Some(3L))
  }

  test("a held delivery above the batch does not stop the multiple ack") {
    assertEquals(AmqpBroker.multipleAckPoint(Set(1L, 2L), Set(1L, 2L, 5L)), Some(2L))
  }

  test("a held delivery below the highest tag that is not in the batch forbids it") {
    assertEquals(AmqpBroker.multipleAckPoint(Set(1L, 3L), Set(1L, 2L, 3L)), None)
  }

  test("an empty batch has no point") {
    assertEquals(AmqpBroker.multipleAckPoint(Set.empty, Set(1L)), None)
  }
}
