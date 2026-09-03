package kots.messaging

import cats.effect.IO
import cats.syntax.all._
import munit.CatsEffectSuite

final class ClassifiedSuite extends CatsEffectSuite {

  private val destination = Names.destination("classified")

  private val classify = Classified.classify { case _: IllegalStateException =>
    MqError.Closed("the client is closed")
  }

  private def classified: IO[Broker[IO, String]] =
    StubBroker.create[IO, String](Capabilities.none).map(Classified.broker(_)(classify))

  test("a failure of the client reaches the caller as its kind") {
    val failing = new Producer[IO, String] {
      def send(message: Message[String]): IO[MessageId] = IO.raiseError(new IllegalStateException("closed"))
      def sendAfter(
        message: Message[String],
        delay: scala.concurrent.duration.FiniteDuration,
      ): IO[MessageId] =
        IO.raiseError(new IllegalStateException("closed"))
      def sendBatch(messages: List[Message[String]]): IO[List[Either[SendFailure, MessageId]]] =
        IO.raiseError(new IllegalStateException("closed"))
    }
    val broker = new Broker[IO, String] {
      def capabilities: Capabilities = Capabilities.none
      def admin: Admin[IO] = Admin.unsupported[IO]
      def events: BrokerEvents[IO] = BrokerEvents.quiet[IO]
      def producer(d: Destination) = cats.effect.kernel.Resource.pure(failing)
      def consumer(d: Destination, s: ConsumerSettings) =
        StubBroker.create[IO, String](Capabilities.none).toResource.flatMap(_.consumer(d, s))
    }
    Classified
      .broker(broker)(classify)
      .producer(destination)
      .use(_.send(Message.of("x")))
      .attempt
      .map(result => assertEquals(result, Left(MqError.Closed("the client is closed"))))
  }

  test("a failure already told is left as it is") {
    val told = MqError.Poison("unreadable")
    assertEquals(classify(told), told)
  }

  test("a failure no rule knows passes through unchanged") {
    val other = new RuntimeException("boom")
    assertEquals(classify(other), other)
  }

  test("a classified broker still carries messages and settles them") {
    classified.flatMap { broker =>
      (broker.producer(destination), broker.consumer(destination, ConsumerSettings.default)).tupled.use {
        case (producer, consumer) =>
          for {
            _ <- producer.send(Message.of("one"))
            _ <- producer.send(Message.of("two"))
            batch <- consumer.receiveBatch(2)
            _ <- consumer.ackAll(batch)
          } yield assertEquals(batch.map(_.envelope.message.payload), List("one", "two"))
      }
    }
  }
}
