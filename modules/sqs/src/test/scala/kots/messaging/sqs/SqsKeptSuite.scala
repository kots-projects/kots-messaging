package kots.messaging.sqs

import cats.effect.IO
import cats.syntax.all._
import kots.messaging._
import munit.CatsEffectSuite

import scala.concurrent.duration._

/** A delivery kept past its lease no longer counts against the prefetch. */
final class SqsKeptSuite extends CatsEffectSuite {

  override def munitIOTimeout: Duration = 2.minutes

  private val settings =
    ConsumerSettings.default.withBackoff(Backoff.none).withLease(1.second).withPrefetch(2)

  private def within(consumer: Consumer[IO, String], left: FiniteDuration): IO[Option[Delivery[IO, String]]] =
    consumer.receive.flatMap {
      case None if left > Duration.Zero => IO.sleep(100.millis) *> within(consumer, left - 100.millis)
      case other                        => IO.pure(other)
    }

  test("a consumer holding a kept message still receives others after more leases than its prefetch") {
    val destination = SqsTestSupport.queue("kept")
    SqsTestSupport.broker.use { broker =>
      (broker.producer(destination), broker.consumer(destination, settings)).tupled.use { case (producer, consumer) =>
        for {
          _ <- producer.send(Message.of("kept"))
          held <- (within(consumer, 10.seconds) <* IO.sleep(1500.millis)).replicateA(3)
          _ <- producer.send(Message.of("other"))
          seen <- within(consumer, 10.seconds)
            .flatMap(found => found.traverse_(d => d.ack.whenA(d.envelope.message.payload == "other")).as(found))
            .map(_.map(_.envelope.message.payload))
            .iterateUntil(_.contains("other"))
            .timeout(30.seconds)
            .attempt
        } yield {
          assertEquals(held.map(_.map(_.envelope.message.payload)), List.fill(3)(Some("kept")))
          assertEquals(seen, Right(Some("other")))
        }
      }
    }
  }
}
