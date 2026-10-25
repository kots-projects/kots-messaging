package kots.messaging.stream

import cats.effect.IO
import cats.effect.testkit.TestControl
import cats.syntax.all._
import kots.messaging._
import kots.messaging.mem.MemBroker
import munit.CatsEffectSuite

import scala.concurrent.duration._

/** Deliveries streamed from a consumer that waits, with no idle interval. */
final class MqStreamWaitingSuite extends CatsEffectSuite {

  private val destination = Names.destination("streamed")

  test("deliveries stream in order as they are sent, with no polling interval") {
    TestControl
      .executeEmbed(
        MemBroker.waiting[IO, String](Entropy.const[IO](1.0), 1.minute).flatMap { broker =>
          (broker.producer(destination), broker.consumer(destination, ConsumerSettings.default)).tupled.use {
            case (producer, consumer) =>
              val sends = List(7.seconds, 13.seconds, 29.seconds)
                .traverse_(at => IO.sleep(at) *> producer.send(Message.of(at.toSeconds.toString)))
              sends.start *> IO.monotonic.flatMap { start =>
                MqStream
                  .waiting(consumer, chunkSize = 10)
                  .evalMap(d => d.ack *> IO.monotonic.map(now => (d.envelope.message.payload, now - start)))
                  .take(3)
                  .compile
                  .toList
              }
          }
        },
      )
      .assertEquals(List(("7", 7.seconds), ("13", 20.seconds), ("29", 49.seconds)))
  }

  test("the stream stops with its scope") {
    TestControl
      .executeEmbed(
        MemBroker.waiting[IO, String](Entropy.const[IO](1.0), 1.minute).flatMap { broker =>
          broker.consumer(destination, ConsumerSettings.default).use { consumer =>
            MqStream.waiting(consumer, chunkSize = 10).interruptAfter(90.seconds).compile.toList
          }
        },
      )
      .assertEquals(Nil)
  }
}
