package kots.messaging.amqp

import cats.effect.IO
import kots.messaging._
import munit.CatsEffectSuite

import scala.concurrent.duration._

final class AmqpClosedSuite extends AmqpSuite {

  test("receiving after the channel is closed fails rather than reporting an empty queue") {
    val destination = queue("closed")
    AmqpTestSupport.broker().use { broker =>
      broker
        .consumer(destination, AmqpTestSupport.settingsWithoutBackoff)
        .use(IO.pure)
        .flatMap(_.receive.attempt)
        .map(result => assert(result.isLeft, "a closed consumer reported an empty queue"))
    }
  }

  test("publishing after the channel is closed fails rather than reporting success") {
    val destination = queue("closed-publish")
    AmqpTestSupport.broker().use { broker =>
      broker
        .producer(destination)
        .use(IO.pure)
        .flatMap(_.send(Message.of("body")).attempt)
        .map(result => assert(result.isLeft, "a closed producer reported a publish"))
    }
  }

  test("releasing a producer whose channel the broker closed does not fail") {
    val destination = queue("broker-closed")
    AmqpTestSupport.broker().use { broker =>
      broker.admin.declare(Names.destination(s"${destination.name}.delay")) *>
        broker
          .producer(destination)
          .use(_.sendAfter(Message.of("body"), 1.second).attempt)
          .attempt
          .map { result =>
            assert(result.isRight, s"the release failed: $result")
            assert(result.exists(_.isLeft), "a delay queue declared with other arguments was accepted")
          }
    }
  }
}
