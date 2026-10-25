package kots.messaging.stream

import cats.effect.SyncIO
import kots.messaging._
import munit.FunSuite

import scala.concurrent.duration.FiniteDuration

/** Draining asks for no clock and no concurrency: it runs on `SyncIO`. */
final class MqStreamSyncSuite extends FunSuite {

  private def delivered(body: String): Delivery[SyncIO, String] =
    new Delivery[SyncIO, String] {
      val envelope: Envelope[String] = Envelope(MessageId(body), Message.of(body), 1, redelivered = false)
      val ack: SyncIO[Unit] = SyncIO.unit
      val reject: SyncIO[Unit] = SyncIO.unit
      val release: SyncIO[Unit] = SyncIO.unit
      val deadLetter: SyncIO[Unit] = SyncIO.unit
      def extend(by: FiniteDuration): SyncIO[Unit] = SyncIO.unit
      val lost: Option[SyncIO[Unit]] = None
    }

  private def batches(left: List[List[String]]): Consumer[SyncIO, String] =
    new Consumer[SyncIO, String] {
      private var rest = left
      def receive: SyncIO[Option[Delivery[SyncIO, String]]] = receiveBatch(1).map(_.headOption)
      def receiveBatch(max: Int): SyncIO[List[Delivery[SyncIO, String]]] =
        SyncIO {
          val next = rest.headOption.getOrElse(Nil)
          rest = rest.drop(1)
          next.map(delivered)
        }
      def ackAll(deliveries: List[Delivery[SyncIO, String]]): SyncIO[Unit] = SyncIO.unit
      def rejectAll(deliveries: List[Delivery[SyncIO, String]]): SyncIO[Unit] = SyncIO.unit
      def releaseAll(deliveries: List[Delivery[SyncIO, String]]): SyncIO[Unit] = SyncIO.unit
      def extendAll(deliveries: List[Delivery[SyncIO, String]], by: FiniteDuration): SyncIO[Unit] =
        SyncIO.unit
    }

  test("drain runs on SyncIO and stops at the first empty batch") {
    val consumer = batches(List(List("a", "b"), List("c"), Nil, List("late")))
    val bodies =
      MqStream.drain(consumer, chunkSize = 2).map(_.envelope.message.payload).compile.toList.unsafeRunSync()
    assertEquals(bodies, List("a", "b", "c"))
  }
}
