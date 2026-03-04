package kots.messaging.amqp

import munit.FunSuite

/** What is checked by hand against a real broker; named here as unrun, never implied. */
final class AmqpManualProbesSuite extends FunSuite {

  test("a broker under a memory alarm reports its block through the events port".ignore) {}

  test("a restarted broker is reconnected to and the consumer keeps receiving".ignore) {}
}
