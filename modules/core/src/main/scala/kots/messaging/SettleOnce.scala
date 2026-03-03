package kots.messaging

import cats.effect.kernel.{Concurrent, Ref}
import cats.syntax.all._

import scala.concurrent.duration.FiniteDuration

/** Refuses a second settlement of a delivery before it reaches the broker. */
object SettleOnce {

  /** Raised when a delivery that was already settled is settled again. */
  final case class AlreadySettled(id: MessageId)
      extends RuntimeException(s"delivery ${id.value} was already settled")

  def consumer[F[_], A](underlying: Consumer[F, A])(implicit F: Concurrent[F]): Consumer[F, A] =
    new Consumer[F, A] {
      def receive: F[Option[Delivery[F, A]]] = underlying.receive.flatMap(_.traverse(guarded))

      def receiveBatch(max: Int): F[List[Delivery[F, A]]] =
        underlying.receiveBatch(max).flatMap(_.traverse(guarded))

      def ackAll(deliveries: List[Delivery[F, A]]): F[Unit] = batch(deliveries)(underlying.ackAll, _.ack)

      def rejectAll(deliveries: List[Delivery[F, A]]): F[Unit] =
        batch(deliveries)(underlying.rejectAll, _.reject)

      def releaseAll(deliveries: List[Delivery[F, A]]): F[Unit] =
        batch(deliveries)(underlying.releaseAll, _.release)

      def extendAll(deliveries: List[Delivery[F, A]], by: FiniteDuration): F[Unit] = {
        val (once, others) = split(deliveries)
        underlying.extendAll(once.map(_.underlying), by) *> others.traverse_(_.extend(by))
      }

      private def guarded(delivery: Delivery[F, A]): F[Delivery[F, A]] =
        F.ref(false).map(new Once[F, A](delivery, _))

      private def batch(deliveries: List[Delivery[F, A]])(
        together: List[Delivery[F, A]] => F[Unit],
        single: Delivery[F, A] => F[Unit],
      ): F[Unit] = {
        val (once, others) = split(deliveries)
        once
          .traverse(_.take)
          .flatMap(taken =>
            taken.collectFirst { case Some(id) => id } match {
              case Some(id) => F.raiseError[Unit](AlreadySettled(id))
              case None     => together(once.map(_.underlying)) *> others.traverse_(single)
            },
          )
      }

      private def split(
        deliveries: List[Delivery[F, A]],
      ): (List[Once[F, A]], List[Delivery[F, A]]) =
        deliveries.partitionMap {
          case delivery: Once[F, A] @unchecked => Left(delivery)
          case other                           => Right(other)
        }
    }

  private final class Once[F[_], A](delivery: Delivery[F, A], settled: Ref[F, Boolean])(implicit
    F: Concurrent[F],
  ) extends Delivery.Delegating[F, A, A](delivery) {
    val envelope: Envelope[A] = delivery.envelope

    def take: F[Option[MessageId]] =
      settled.getAndSet(true).map(already => Option.when(already)(envelope.id))

    private def once(settle: F[Unit]): F[Unit] =
      take.flatMap {
        case Some(id) => F.raiseError[Unit](AlreadySettled(id))
        case None     => settle
      }

    override def ack: F[Unit] = once(delivery.ack)
    override def reject: F[Unit] = once(delivery.reject)
    override def release: F[Unit] = once(delivery.release)
    override def deadLetter: F[Unit] = once(delivery.deadLetter)
  }
}
