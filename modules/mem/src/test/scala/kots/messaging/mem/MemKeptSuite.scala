package kots.messaging.mem

import cats.effect.IO
import cats.effect.testkit.TestControl
import cats.syntax.all._
import kots.messaging._
import munit.CatsEffectSuite

import scala.concurrent.duration._

/** A message whose leases run out past the budget, with nowhere to park. */
final class MemKeptSuite extends CatsEffectSuite {

  private val settings =
    ConsumerSettings.default.withLease(1.second).withBackoff(Backoff.none).withMaxAttempts(2)

  private val destination = Names.destination("kept")

  test("a message whose leases run out past the budget stays on its destination") {
    TestControl
      .executeEmbed(
        MemBroker.create[IO, String](Entropy.const[IO](1.0)).flatMap { b =>
          (b.producer(destination), b.consumer(destination, settings)).tupled.use {
            case (producer, consumer) =>
              producer.send(Message.of("kept")) *>
                (consumer.receive *> IO.sleep(2.seconds)).replicateA_(4) *>
                consumer.receive.map(_.map(_.envelope.message.payload))
          }
        },
      )
      .assertEquals(Some("kept"))
  }
}
