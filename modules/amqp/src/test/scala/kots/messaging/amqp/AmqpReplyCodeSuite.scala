package kots.messaging.amqp

import munit.FunSuite

final class AmqpReplyCodeSuite extends FunSuite {

  test("each return code of the protocol maps to its own failure") {
    assertEquals(
      AmqpPublishFailed.returned(312, "NO_ROUTE", "q"),
      AmqpPublishFailed.Unroutable("q", "NO_ROUTE"),
    )
    assertEquals(
      AmqpPublishFailed.returned(313, "NO_CONSUMERS", "q"),
      AmqpPublishFailed.NoConsumers("q", "NO_CONSUMERS"),
    )
    assertEquals(
      AmqpPublishFailed.returned(404, "NOT_FOUND", "q"),
      AmqpPublishFailed.NotFound("q", "NOT_FOUND"),
    )
  }

  test("any other code is a refusal that names the code") {
    val failure = AmqpPublishFailed.returned(541, "INTERNAL", "q")
    assertEquals(failure, AmqpPublishFailed.Refused("541 INTERNAL on q"))
  }
}
