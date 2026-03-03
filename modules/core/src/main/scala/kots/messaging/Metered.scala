package kots.messaging

import cats.Monad
import cats.effect.kernel.Clock
import cats.syntax.all._

import scala.concurrent.duration.FiniteDuration

/** Wraps a producer or a consumer with the metrics port. */
object Metered {

  def producer[F[_], A](underlying: Producer[F, A], metrics: MqMetrics[F])(implicit
    F: Monad[F],
    clock: Clock[F],
  ): Producer[F, A] =
    new Producer[F, A] {
      def send(message: Message[A]): F[MessageId] = measured(underlying.send(message))

      def sendAfter(message: Message[A], delay: FiniteDuration): F[MessageId] =
        measured(underlying.sendAfter(message, delay))

      def sendBatch(messages: List[Message[A]]): F[List[Either[SendFailure, MessageId]]] =
        clock.timed(underlying.sendBatch(messages)).flatMap { case (elapsed, outcomes) =>
          metrics.publishLatency(elapsed) *>
            outcomes.traverse_(outcome => metrics.published.whenA(outcome.isRight)).as(outcomes)
        }

      private def measured(publish: F[MessageId]): F[MessageId] =
        clock.timed(publish).flatMap { case (elapsed, id) =>
          metrics.publishLatency(elapsed) *> metrics.published.as(id)
        }
    }

  def consumer[F[_], A](underlying: Consumer[F, A], metrics: MqMetrics[F])(implicit
    F: Monad[F],
    clock: Clock[F],
  ): Consumer[F, A] =
    new Consumer[F, A] {
      def receive: F[Option[Delivery[F, A]]] =
        measured(underlying.receive.map(_.toList)).map(_.headOption)

      def receiveBatch(max: Int): F[List[Delivery[F, A]]] =
        measured(underlying.receiveBatch(max))

      def ackAll(deliveries: List[Delivery[F, A]]): F[Unit] = {
        val (metered, others) = split(deliveries)
        underlying.ackAll(metered.map(_.underlying)) *>
          metered.traverse_(_.acknowledge) *>
          others.traverse_(_.ack)
      }

      def rejectAll(deliveries: List[Delivery[F, A]]): F[Unit] = {
        val (metered, others) = split(deliveries)
        underlying.rejectAll(metered.map(_.underlying)) *>
          metered.traverse_(_.rejection) *>
          others.traverse_(_.reject)
      }

      def releaseAll(deliveries: List[Delivery[F, A]]): F[Unit] = {
        val (metered, others) = split(deliveries)
        underlying.releaseAll(metered.map(_.underlying)) *>
          metered.traverse_(_.releasing) *>
          others.traverse_(_.release)
      }

      def extendAll(deliveries: List[Delivery[F, A]], by: FiniteDuration): F[Unit] = {
        val (metered, others) = split(deliveries)
        underlying.extendAll(metered.map(_.underlying), by) *> others.traverse_(_.extend(by))
      }

      private def split(
        deliveries: List[Delivery[F, A]],
      ): (List[Settled[F, A]], List[Delivery[F, A]]) =
        deliveries.partitionMap {
          case delivery: Settled[F, A] @unchecked => Left(delivery)
          case other                              => Right(other)
        }

      private def measured(read: F[List[Delivery[F, A]]]): F[List[Delivery[F, A]]] =
        clock.timed(read).flatMap { case (elapsed, deliveries) =>
          metrics.receiveLatency(elapsed) *>
            deliveries.traverse_(delivery =>
              metrics.received *> metrics.redelivered.whenA(delivery.envelope.attempt > 1),
            ) *>
            clock.monotonic.map(at => deliveries.map(new Settled(_, metrics, at)))
        }
    }

  private final class Settled[F[_], A](
    delivery: Delivery[F, A],
    metrics: MqMetrics[F],
    receivedAt: FiniteDuration,
  )(implicit F: Monad[F], clock: Clock[F])
      extends Delivery.Delegating[F, A, A](delivery) {
    val envelope: Envelope[A] = delivery.envelope

    def acknowledge: F[Unit] =
      clock.monotonic.flatMap(now => metrics.timeToAck(now - receivedAt)) *> metrics.acknowledged

    override def ack: F[Unit] = delivery.ack *> acknowledge

    def rejection: F[Unit] = metrics.rejected

    def releasing: F[Unit] = metrics.released

    override def reject: F[Unit] = delivery.reject *> rejection

    override def release: F[Unit] = delivery.release *> releasing

    override def deadLetter: F[Unit] = delivery.deadLetter *> metrics.deadLettered
  }
}
