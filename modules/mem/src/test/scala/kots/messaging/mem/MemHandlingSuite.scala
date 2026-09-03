package kots.messaging.mem

import cats.effect.IO
import cats.effect.testkit.TestControl
import cats.syntax.all._
import kots.messaging._
import munit.CatsEffectSuite

import scala.concurrent.duration._

final class MemHandlingSuite extends CatsEffectSuite {

  private val destination = Names.destination("handled")

  private val settings =
    ConsumerSettings.default.withLease(4.seconds).withBackoff(Backoff.none)

  private def run[A](
    f: (Producer[IO, String], Consumer[IO, String], Consumer[IO, String]) => IO[A],
  ): IO[A] =
    TestControl.executeEmbed(
      MemBroker.create[IO, String](Entropy.const[IO](1.0)).flatMap { broker =>
        (
          broker.producer(destination),
          broker.consumer(destination, settings),
          broker.consumer(destination, settings),
        ).tupled.use { case (producer, first, second) => f(producer, first, second) }
      },
    )

  test("a handler that outlives its lease keeps its message") {
    val handling = Handling.default.renewingEvery(1.second)
    run { (producer, first, second) =>
      for {
        _ <- producer.send(Message.of("body"))
        handled <- Semantics.process(first, handling)(_ => IO.sleep(10.seconds).as(Settlement.Done))
        stolen <- second.receive
      } yield {
        assertEquals(handled.map(_.message.payload), Some("body"))
        assertEquals(stolen.map(_.envelope.attempt), None)
      }
    }
  }

  test("a handler that is not renewed loses its message to another consumer") {
    run { (producer, first, second) =>
      for {
        _ <- producer.send(Message.of("body"))
        handled <- Semantics
          .process(first, Handling.default)(_ => IO.sleep(10.seconds).as(Settlement.Done))
          .start
        _ <- IO.sleep(5.seconds)
        stolen <- second.receive
        _ <- handled.cancel
      } yield assertEquals(stolen.map(_.envelope.attempt), Some(2))
    }
  }

  test("a handler past its time limit is canceled and settled by the stated outcome") {
    val handling = Handling.default.withTimeout(2.seconds, Settlement.Retry)
    run { (producer, first, _) =>
      for {
        _ <- producer.send(Message.of("body"))
        _ <- Semantics.process(first, handling)(_ => IO.never[Settlement])
        again <- first.receive
      } yield assertEquals(again.map(_.envelope.attempt), Some(2))
    }
  }

  test("a time limit can park the message instead of retrying it") {
    val parked = Names.destination("handled-dead")
    val handling = Handling.default.withTimeout(2.seconds, Settlement.DeadLetter)
    TestControl.executeEmbed(
      MemBroker.create[IO, String](Entropy.const[IO](1.0)).flatMap { broker =>
        (
          broker.producer(destination),
          broker.consumer(destination, settings.withDeadLetter(parked)),
          broker.consumer(parked, settings),
        ).tupled.use { case (producer, consumer, dead) =>
          for {
            _ <- producer.send(Message.of("body"))
            _ <- Semantics.process(consumer, handling)(_ => IO.never[Settlement])
            parkedMessage <- dead.receive
            source <- consumer.receive
          } yield {
            assertEquals(parkedMessage.map(_.envelope.message.payload), Some("body"))
            assertEquals(source.map(_.envelope.attempt), None)
          }
        }
      },
    )
  }

  test("a handler within its time limit is left alone") {
    val handling = Handling.default.withTimeout(10.seconds, Settlement.Retry)
    run { (producer, first, _) =>
      for {
        _ <- producer.send(Message.of("body"))
        _ <- Semantics.process(first, handling)(_ => IO.sleep(1.second).as(Settlement.Done))
        again <- first.receive
      } yield assertEquals(again.map(_.envelope.attempt), None)
    }
  }

  test("a message keeps its original expiry through redeliveries") {
    val expiring =
      ConsumerSettings.default.withLease(10.seconds).withBackoff(Backoff(1.second, 1.0, 1.second, 0.0))
    TestControl.executeEmbed(
      MemBroker.create[IO, String](Entropy.const[IO](1.0)).flatMap { broker =>
        (
          broker.producer(destination),
          broker.consumer(destination, expiring),
        ).tupled.use { case (producer, consumer) =>
          for {
            _ <- producer
              .send(Message.of("body").withProperties(MessageProperties.default.withExpiry(5.seconds)))
            first <- consumer.receive
            _ <- first.traverse_(_.reject)
            _ <- IO.sleep(3.seconds)
            second <- consumer.receive
            _ <- second.traverse_(_.reject)
            _ <- IO.sleep(3.seconds)
            third <- consumer.receive
          } yield {
            assertEquals(first.map(_.envelope.attempt), Some(1))
            assertEquals(second.map(_.envelope.attempt), Some(2))
            assertEquals(third, None)
          }
        }
      },
    )
  }

  test("an expired ready message is dropped before a receive looks for deliveries") {
    TestControl.executeEmbed(
      MemBroker.create[IO, String](Entropy.const[IO](1.0)).flatMap { broker =>
        (broker.producer(destination), broker.consumer(destination, settings)).tupled.use {
          case (producer, consumer) =>
            for {
              _ <- producer
                .send(Message.of("fleeting").withProperties(MessageProperties.default.withExpiry(1.second)))
              _ <- IO.sleep(2.seconds)
              delivered <- consumer.receive
              depth <- broker.admin.depth(destination)
              _ <- producer.send(Message.of("lasting"))
              kept <- consumer.receive
            } yield {
              assertEquals(delivered, None)
              assertEquals(depth, Some(0L))
              assertEquals(kept.map(_.envelope.message.payload), Some("lasting"))
            }
        }
      },
    )
  }
}
