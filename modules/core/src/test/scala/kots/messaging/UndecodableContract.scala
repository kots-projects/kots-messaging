package kots.messaging

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all._
import munit.CatsEffectSuite

import scala.concurrent.duration._

/** An unreadable message with nowhere to park is kept and reported. */
abstract class UndecodableContract extends CatsEffectSuite {

  def bytes: Resource[IO, Broker[IO, Array[Byte]]]

  override def munitIOTimeout: Duration = 3.minutes

  private val unreadable: List[Byte] = List(0xc3, 0x28).map(_.toByte)

  private val settings: ConsumerSettings =
    ConsumerSettings.default.withBackoff(Backoff.none).withLease(5.seconds)

  private def fresh(label: String): Destination =
    Names.destination(s"${getClass.getSimpleName}-$label-${java.lang.Long.toHexString(System.nanoTime())}")

  private def within[A](attempt: IO[Option[A]], deadline: FiniteDuration): IO[Option[A]] =
    attempt.flatMap {
      case None if deadline > Duration.Zero => IO.sleep(100.millis) *> within(attempt, deadline - 100.millis)
      case other                            => IO.pure(other)
    }

  private def declared[A](raw: Broker[IO, Array[Byte]], destination: Destination)(use: IO[A]): IO[A] = {
    val topology = raw.capabilities.has(Capability.Topology)
    raw.admin.declare(destination).whenA(topology) *> use.guarantee(
      raw.admin.delete(destination).whenA(topology),
    )
  }

  test("an unreadable message without a dead-letter destination raises Poison and stays") {
    bytes.use { raw =>
      val source = fresh("kept")
      declared(raw, source) {
        for {
          _ <- raw.producer(source).use(_.send(Message.of(unreadable.toArray)))
          failed <- Transcode
            .broker(raw, Codec.utf8)
            .consumer(source, settings)
            .use(consumer => within(consumer.receive.attempt.map(_.sequence), 60.seconds))
          kept <- raw
            .consumer(source, settings)
            .use(consumer => within(consumer.receive, 60.seconds).flatTap(_.traverse_(_.ack)))
        } yield {
          assert(failed.exists(_.left.exists(_.isInstanceOf[MqError.Poison])), failed.toString)
          assertEquals(kept.map(_.envelope.message.payload.toList), Some(unreadable))
        }
      }
    }
  }
}
