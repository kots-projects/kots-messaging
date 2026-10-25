package kots.messaging.mem

import cats.effect.IO
import cats.effect.testkit.TestControl
import cats.syntax.all._
import kots.messaging._
import munit.CatsEffectSuite

import scala.concurrent.duration._

/** A memory receive that waits for a message instead of returning empty. */
final class MemWaitingSuite extends CatsEffectSuite {

  private val settings = ConsumerSettings.default.withLease(10.seconds).withBackoff(Backoff.none)

  private val destination = Names.destination("waiting")

  private def timed[A](
    body: (Producer[IO, String], Consumer[IO, String], Consumer[IO, String]) => IO[A],
  ): IO[(A, FiniteDuration)] =
    TestControl.executeEmbed(
      MemBroker.waiting[IO, String](Entropy.const[IO](1.0), 1.minute).flatMap { broker =>
        (
          broker.producer(destination),
          broker.consumer(destination, settings),
          broker.consumer(destination, settings),
        ).tupled.use { case (producer, first, second) =>
          IO.monotonic.flatMap(start =>
            body(producer, first, second).flatMap(a => IO.monotonic.map(end => (a, end - start))),
          )
        }
      },
    )

  test("a waiting receive returns as soon as a message is sent") {
    timed((producer, consumer, _) =>
      (IO.sleep(30.seconds) *> producer.send(Message.of("late"))).start *> consumer.receive.map(
        _.map(_.envelope.message.payload),
      ),
    )
      .assertEquals((Some("late"), 30.seconds))
  }

  test("a waiting receive gives up after its wait with nothing") {
    timed((_, consumer, _) => consumer.receive.map(_.isEmpty)).assertEquals((true, 1.minute))
  }

  test("a delayed message wakes a waiting receive when it becomes visible") {
    timed((producer, consumer, _) =>
      producer.sendAfter(Message.of("delayed"), 20.seconds) *> consumer.receive.map(
        _.map(_.envelope.message.payload),
      ),
    )
      .assertEquals((Some("delayed"), 20.seconds))
  }

  test("an expired lease wakes another waiting receiver") {
    timed { (producer, first, second) =>
      producer.send(Message.of("held")) *> first.receive *> second.receive.map(_.map(_.envelope.attempt))
    }.assertEquals((Some(2), 10.seconds))
  }

  test("a released delivery wakes a waiting receiver at once") {
    timed { (producer, first, second) =>
      producer.send(Message.of("back")) *> first.receive.flatMap(held =>
        (IO.sleep(5.seconds) *> held.traverse_(_.release)).start,
      ) *>
        second.receive.map(_.map(_.envelope.message.payload))
    }.assertEquals((Some("back"), 5.seconds))
  }

  test("a broker made without a wait still returns empty at once") {
    TestControl
      .executeEmbed(
        MemBroker
          .create[IO, String](Entropy.const[IO](1.0))
          .flatMap(
            _.consumer(destination, settings)
              .use(c => IO.monotonic.flatMap(s => c.receive *> IO.monotonic.map(_ - s))),
          ),
      )
      .assertEquals(Duration.Zero)
  }
}
