package kots.messaging.amqp

import cats.effect.IO
import cats.syntax.all._
import kots.messaging._
import scala.concurrent.duration._

final class AmqpMandatorySuite extends AmqpSuite {

  private val settings = AmqpSettings.local(AmqpTestSupport.uri).withMandatory(true)

  // The bound is against a sleep, not a round trip: a publish that polls for
  // a return it already has spends half a second per message (R-38).
  test("a mandatory publish that routes does not wait for a return") {
    val destination = queue("mandatory-routed")
    val bodies = List.range(0, 20).map(index => Message.of(s"body-$index"))
    AmqpTestSupport.broker(settings).use { broker =>
      (
        broker.consumer(destination, AmqpTestSupport.settingsWithoutBackoff.withPrefetch(32)),
        broker.producer(destination),
      ).tupled.use { case (consumer, producer) =>
        for {
          start <- IO.monotonic
          ids <- bodies.traverse(producer.send)
          elapsed <- IO.monotonic.map(_ - start)
          received <- CapabilityChecks.batchWithin(consumer, bodies.size, 60.seconds)
          _ <- consumer.ackAll(received)
        } yield {
          assertEquals(ids.distinct.size, bodies.size)
          assertEquals(received.size, bodies.size)
          assert(elapsed < 5.seconds, s"twenty mandatory publishes took $elapsed")
        }
      }
    }
  }
}
