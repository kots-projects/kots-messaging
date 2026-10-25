package kots.messaging.mem

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.effect.testkit.TestControl
import cats.syntax.all._
import kots.messaging._
import munit.CatsEffectSuite

import scala.concurrent.duration._

/** Expired leases returned on a timer, with no receive. */
final class MemSweptSuite extends CatsEffectSuite {

  private val settings = ConsumerSettings.default.withLease(10.seconds).withBackoff(Backoff.none)

  private val destination = Names.destination("swept")

  private def depthAfterLease(broker: Resource[IO, Broker[IO, String]]): IO[(Option[Long], Option[Long])] =
    TestControl.executeEmbed(
      broker.use { b =>
        (b.producer(destination), b.consumer(destination, settings)).tupled.use { case (producer, consumer) =>
          producer.send(Message.of("body")) *> consumer.receive *> b.admin.depth(destination).flatMap {
            held =>
              IO.sleep(20.seconds) *> b.admin.depth(destination).map((held, _))
          }
        }
      },
    )

  test("a swept broker returns an expired lease with no receive") {
    depthAfterLease(MemBroker.swept[IO, String](Entropy.const[IO](1.0), 5.seconds))
      .assertEquals((Some(0L), Some(1L)))
  }

  test("a broker without the sweep returns it only on the next receive") {
    depthAfterLease(Resource.eval(MemBroker.create[IO, String](Entropy.const[IO](1.0))))
      .assertEquals((Some(0L), Some(0L)))
  }

  test("the sweep ends with its resource") {
    TestControl
      .executeEmbed(
        MemBroker.swept[IO, String](Entropy.const[IO](1.0), 5.seconds).allocated.flatMap {
          case (b, release) =>
            (b.producer(destination), b.consumer(destination, settings)).tupled.allocated.flatMap {
              case ((producer, consumer), _) =>
                producer.send(Message.of("body")) *> consumer.receive *> release *> IO
                  .sleep(30.seconds) *> b.admin.depth(destination)
            }
        },
      )
      .assertEquals(Some(0L))
  }
}
