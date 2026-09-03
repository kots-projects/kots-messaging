package kots.messaging.mem

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all._
import kots.messaging._
import munit.CatsEffectSuite

final class MemTranscodedSuite extends QueueContract {

  def broker: Resource[IO, Broker[IO, String]] =
    Resource
      .eval(MemBroker.create[IO, Array[Byte]](Entropy.const[IO](1.0)))
      .map(Transcode.broker(_, Codec.utf8))
}

final class MemTranscodeFailureSuite extends CatsEffectSuite {

  private val destination = Names.destination("undecodable")

  private val ints: Codec[Int] =
    new Codec[Int] {
      def encode(value: Int): Array[Byte] = Codec.utf8.encode(value.toString)
      def decode(bytes: Array[Byte]): Either[CodecError, Int] =
        Codec.utf8.decode(bytes).flatMap(_.toIntOption.toRight(CodecError("not a base-10 int")))
    }

  test("an undecodable payload fails the receive with a parse error") {
    for {
      raw <- MemBroker.create[IO, Array[Byte]](Entropy.const[IO](1.0))
      typed = Transcode.broker(raw, ints)
      result <- (
        raw.producer(destination),
        typed.consumer(destination, ConsumerSettings.default),
      ).tupled.use { case (bytes, consumer) =>
        bytes.send(Message.of(Codec.utf8.encode("seven"))) *> consumer.receive.attempt
      }
    } yield assert(result.left.exists(_.isInstanceOf[CodecError]))
  }
}

final class MemTranscodeRedeliveredSuite extends CatsEffectSuite {

  private val destination = Names.destination("redelivered")

  test("a transcoded redelivery keeps the redelivered flag") {
    for {
      raw <- MemBroker.create[IO, Array[Byte]](Entropy.const[IO](1.0))
      typed = Transcode.broker(raw, Codec.utf8)
      flags <- (
        typed.producer(destination),
        typed.consumer(destination, ConsumerSettings.default.withBackoff(Backoff.none)),
      ).tupled.use { case (producer, consumer) =>
        for {
          _ <- producer.send(Message.of("body"))
          first <- consumer.receive
          _ <- first.traverse_(_.reject)
          second <- consumer.receive
        } yield (first.map(_.envelope.redelivered), second.map(_.envelope.redelivered))
      }
    } yield assertEquals(flags, (Some(false), Some(true)))
  }
}

final class MemStackedSuite extends QueueContract {

  def broker: Resource[IO, Broker[IO, String]] =
    Resource.eval(
      for {
        raw <- MemBroker.create[IO, Array[Byte]](Entropy.const[IO](1.0))
        probe <- MetricsProbe.create
      } yield stacked(Transcode.broker(raw, Codec.utf8), raw, probe),
    )

  private def stacked(
    typed: Broker[IO, String],
    raw: Broker[IO, Array[Byte]],
    probe: MetricsProbe,
  ): Broker[IO, String] =
    new Broker[IO, String] {
      val capabilities: Capabilities = raw.capabilities
      val admin: Admin[IO] = raw.admin
      val events: BrokerEvents[IO] = raw.events

      def producer(destination: Destination): Resource[IO, Producer[IO, String]] =
        typed.producer(destination).map(Metered.producer(_, probe))

      def consumer(
        destination: Destination,
        settings: ConsumerSettings,
      ): Resource[IO, Consumer[IO, String]] =
        raw
          .consumer(destination, settings)
          .evalMap(RateLimit.tokenBucket(_, 1000.0, 100))
          .map(Transcode.consumer(_, Codec.utf8))
          .map(Metered.consumer(_, probe))
    }
}
