package kots.messaging

import cats.effect.IO
import cats.effect.testkit.TestControl
import cats.syntax.all._
import munit.CatsEffectSuite

import scala.concurrent.duration._

final class StubBrokerSuite extends CatsEffectSuite {

  private val destination = Names.destination("stubbed")

  private def run[A](settings: ConsumerSettings)(
    f: (StubBroker.Recording[IO, String], Producer[IO, String], Consumer[IO, String]) => IO[A],
  ): IO[A] =
    TestControl.executeEmbed(
      StubBroker.create[IO, String](Capabilities.none).flatMap { broker =>
        (broker.producer(destination), broker.consumer(destination, settings)).tupled.use {
          case (producer, consumer) => f(broker, producer, consumer)
        }
      },
    )

  test("a consumer holds no more deliveries than its prefetch") {
    run(ConsumerSettings.default.withPrefetch(2)) { (_, producer, consumer) =>
      for {
        _ <- List("a", "b", "c").traverse_(body => producer.send(Message.of(body)))
        first <- consumer.receiveBatch(10)
        blocked <- consumer.receiveBatch(10)
        _ <- first.traverse_(_.ack)
        rest <- consumer.receiveBatch(10)
      } yield {
        assertEquals(first.size, 2)
        assertEquals(blocked.size, 0)
        assertEquals(rest.size, 1)
      }
    }
  }

  test("a message past its attempt budget is parked, not received again") {
    run(ConsumerSettings.default.withMaxAttempts(2)) { (broker, producer, consumer) =>
      for {
        _ <- producer.send(Message.of("body"))
        first <- consumer.receive
        _ <- first.traverse_(_.reject)
        second <- consumer.receive
        _ <- second.traverse_(_.reject)
        third <- consumer.receive
        parked <- broker.parked
      } yield {
        assertEquals(second.map(_.envelope.attempt), Some(2))
        assertEquals(third, None)
        assertEquals(parked.map(_.message.payload), List("body"))
      }
    }
  }

  test("a delivery held past its lease is received again") {
    run(ConsumerSettings.default.withLease(10.seconds)) { (_, producer, consumer) =>
      for {
        _ <- producer.send(Message.of("body"))
        first <- consumer.receive
        early <- consumer.receive
        _ <- IO.sleep(11.seconds)
        again <- consumer.receive
      } yield {
        assertEquals(first.map(_.envelope.attempt), Some(1))
        assertEquals(early, None)
        assertEquals(again.map(_.envelope.attempt), Some(2))
      }
    }
  }

  test("an extended lease postpones the redelivery") {
    run(ConsumerSettings.default.withLease(10.seconds)) { (_, producer, consumer) =>
      for {
        _ <- producer.send(Message.of("body"))
        first <- consumer.receive
        _ <- first.traverse_(_.extend(30.seconds))
        _ <- IO.sleep(20.seconds)
        held <- consumer.receive
        _ <- IO.sleep(21.seconds)
        again <- consumer.receive
      } yield {
        assertEquals(held, None)
        assertEquals(again.map(_.envelope.attempt), Some(2))
      }
    }
  }

  test("every settlement is recorded as the call that was made") {
    run(ConsumerSettings.default) { (broker, producer, consumer) =>
      for {
        _ <- List("a", "b", "c").traverse_(body => producer.send(Message.of(body)))
        batch <- consumer.receiveBatch(3)
        _ <- consumer.ackAll(batch)
        calls <- broker.calls
      } yield assertEquals(calls, List(StubBroker.Call.AckAll(batch.map(_.envelope.id))))
    }
  }
}
