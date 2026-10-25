package kots.messaging.amqp

import cats.effect.IO
import cats.syntax.all._
import kots.messaging._

import scala.concurrent.duration._

final class AmqpRestartSuite extends AmqpSuite {

  override def munitIOTimeout: Duration = 240.seconds

  private def recovered(consumer: Consumer[IO, String], size: Int): IO[List[Delivery[IO, String]]] = {
    def poll(held: List[Delivery[IO, String]]): IO[List[Delivery[IO, String]]] =
      if (held.size >= size) IO.pure(held)
      else
        consumer.receiveBatch(size - held.size).attempt.flatMap {
          case Right(more) if more.nonEmpty => poll(held ::: more)
          case _                            => IO.sleep(250.millis) *> poll(held)
        }
    poll(Nil).timeoutTo(120.seconds, IO.pure(Nil))
  }

  test("a delivery held across a broker restart cannot be acknowledged silently") {
    val source = queue("restart-stale")
    AmqpTestSupport.broker().use { broker =>
      (broker.consumer(source, AmqpTestSupport.settingsWithoutBackoff), broker.producer(source)).tupled.use {
        case (consumer, producer) =>
          for {
            _ <- producer.send(Message.of("one"))
            _ <- producer.send(Message.of("two"))
            held <- CapabilityChecks.receiveWithin(consumer, 30.seconds)
            _ <- AmqpTestSupport.restartBroker
            again <- recovered(consumer, 2)
            stale <- held.traverse(_.ack.attempt)
            _ <- consumer.ackAll(again)
          } yield {
            assertEquals(again.map(_.envelope.message.payload).sorted, List("one", "two"))
            assert(
              stale.exists(_.left.exists(_.isInstanceOf[MqError.Closed])),
              s"a stale acknowledgement was accepted: $stale",
            )
          }
      }
    }
  }

  test("the prefetch bound is right after a restart because the dead handles are forgotten") {
    val source = queue("restart-prefetch")
    val bound = AmqpTestSupport.settingsWithoutBackoff.withPrefetch(2)
    AmqpTestSupport.broker().use { broker =>
      (broker.consumer(source, bound), broker.producer(source)).tupled.use { case (consumer, producer) =>
        for {
          _ <- List("a", "b", "c", "d").traverse_(body => producer.send(Message.of(body)))
          held <- CapabilityChecks.batchWithin(consumer, 2, 30.seconds)
          _ <- AmqpTestSupport.restartBroker
          after <- recovered(consumer, 2)
          _ <- consumer.ackAll(after)
        } yield {
          assertEquals(held.size, 2)
          assertEquals(after.size, 2)
        }
      }
    }
  }

  test("a handler running across a broker restart is canceled and the message comes back") {
    val source = queue("restart-handler")
    AmqpTestSupport.broker().use { broker =>
      (broker.consumer(source, AmqpTestSupport.settingsWithoutBackoff), broker.producer(source)).tupled.use {
        case (consumer, producer) =>
          for {
            _ <- producer.send(Message.of("body"))
            held <- CapabilityChecks.receiveWithin(consumer, 30.seconds)
            canceled <- IO.deferred[Unit]
            running <- held
              .traverse(delivery =>
                Semantics.settleWith(delivery, Handling.default)(_ =>
                  IO.never[Settlement].onCancel(canceled.complete(()).void),
                ),
              )
              .start
            _ <- IO.sleep(500.millis)
            _ <- AmqpTestSupport.restartBroker
            _ <- canceled.get.timeout(120.seconds)
            _ <- running.join
            again <- recovered(consumer, 1)
            _ <- consumer.ackAll(again)
          } yield assertEquals(again.map(_.envelope.message.payload), List("body"))
      }
    }
  }

  test("a recovery is one condition on the events port and it ends after the window") {
    AmqpTestSupport.broker(AmqpSettings.local(AmqpTestSupport.uri).withRecoveryWindow(25.seconds)).use {
      broker =>
        for {
          before <- broker.events.recovering
          _ <- AmqpTestSupport.restartBroker
          during <- (IO
            .sleep(250.millis) *> broker.events.recovering).iterateUntil(_.isDefined).timeout(120.seconds)
          after <- (IO
            .sleep(500.millis) *> broker.events.recovering).iterateUntil(_.isEmpty).timeout(90.seconds)
        } yield {
          assertEquals(before, None)
          assert(during.exists(_.contains("recovered")), during.toString)
          assertEquals(after, None)
        }
    }
  }
}
