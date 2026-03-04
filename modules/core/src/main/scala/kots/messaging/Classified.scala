package kots.messaging

import cats.MonadThrow
import cats.effect.kernel.{MonadCancelThrow, Resource}
import cats.syntax.all._

import scala.concurrent.duration.FiniteDuration

/** Puts every failure of a broker through one classification at its edge. */
object Classified {

  /** What the core itself raises, told by kind. */
  val core: PartialFunction[Throwable, MqError] = {
    case error: CodecError                => MqError.Poison(error.description, Some(error))
    case error: CapabilityUnsupported     => MqError.Unsupported(error.getMessage, Some(error))
    case error: SendRefused               => MqError.Refused(error.getMessage, Some(error))
    case error: SettleOnce.AlreadySettled => MqError.Refused(error.getMessage, Some(error))
  }

  /** The failure as the taxonomy tells it; a failure already told is left as it is. */
  def classify(by: PartialFunction[Throwable, MqError]): Throwable => Throwable = {
    case told: MqError => told
    case other         => by.applyOrElse(other, (_: Throwable) => other)
  }

  def broker[F[_], A](underlying: Broker[F, A])(classify: Throwable => Throwable)(implicit
    F: MonadCancelThrow[F],
  ): Broker[F, A] =
    new Broker[F, A] {
      val capabilities: Capabilities = underlying.capabilities

      val events: BrokerEvents[F] = new BrokerEvents[F] {
        val blocked: F[Option[String]] = underlying.events.blocked.adaptError { case e => classify(e) }
        val recovering: F[Option[String]] = underlying.events.recovering.adaptError { case e => classify(e) }
      }

      val admin: Admin[F] = new Admin[F] {
        def depth(destination: Destination): F[Option[Long]] =
          underlying.admin.depth(destination).adaptError { case e => classify(e) }

        def declare(destination: Destination): F[Unit] =
          underlying.admin.declare(destination).adaptError { case e => classify(e) }

        def purge(destination: Destination): F[Option[Long]] =
          underlying.admin.purge(destination).adaptError { case e => classify(e) }

        def delete(destination: Destination): F[Unit] =
          underlying.admin.delete(destination).adaptError { case e => classify(e) }
      }

      def producer(destination: Destination): Resource[F, Producer[F, A]] =
        underlying
          .producer(destination)
          .handleErrorWith[Producer[F, A]](e =>
            Resource.raiseError[F, Producer[F, A], Throwable](classify(e)),
          )
          .map(producerOf(_, classify))

      def consumer(
        destination: Destination,
        settings: ConsumerSettings,
      ): Resource[F, Consumer[F, A]] =
        underlying
          .consumer(destination, settings)
          .handleErrorWith[Consumer[F, A]](e =>
            Resource.raiseError[F, Consumer[F, A], Throwable](classify(e)),
          )
          .map(consumerOf(_, classify))
    }

  private def producerOf[F[_], A](underlying: Producer[F, A], classify: Throwable => Throwable)(implicit
    F: MonadThrow[F],
  ): Producer[F, A] =
    new Producer[F, A] {
      def send(message: Message[A]): F[MessageId] =
        underlying.send(message).adaptError { case e => classify(e) }

      def sendAfter(message: Message[A], delay: FiniteDuration): F[MessageId] =
        underlying.sendAfter(message, delay).adaptError { case e => classify(e) }

      def sendBatch(messages: List[Message[A]]): F[List[Either[SendFailure, MessageId]]] =
        underlying.sendBatch(messages).adaptError { case e => classify(e) }
    }

  private def consumerOf[F[_], A](underlying: Consumer[F, A], classify: Throwable => Throwable)(implicit
    F: MonadThrow[F],
  ): Consumer[F, A] =
    new Consumer[F, A] {
      def receive: F[Option[Delivery[F, A]]] =
        underlying.receive.map(_.map(new Told(_, classify): Delivery[F, A])).adaptError { case e =>
          classify(e)
        }

      def receiveBatch(max: Int): F[List[Delivery[F, A]]] =
        underlying
          .receiveBatch(max)
          .map(_.map(new Told(_, classify): Delivery[F, A]))
          .adaptError { case e => classify(e) }

      def ackAll(deliveries: List[Delivery[F, A]]): F[Unit] = batch(underlying.ackAll, deliveries)
      def rejectAll(deliveries: List[Delivery[F, A]]): F[Unit] = batch(underlying.rejectAll, deliveries)
      def releaseAll(deliveries: List[Delivery[F, A]]): F[Unit] = batch(underlying.releaseAll, deliveries)

      def extendAll(deliveries: List[Delivery[F, A]], by: FiniteDuration): F[Unit] =
        underlying.extendAll(unwrap(deliveries), by).adaptError { case e => classify(e) }

      private def batch(call: List[Delivery[F, A]] => F[Unit], deliveries: List[Delivery[F, A]]): F[Unit] =
        call(unwrap(deliveries)).adaptError { case e => classify(e) }

      private def unwrap(deliveries: List[Delivery[F, A]]): List[Delivery[F, A]] =
        deliveries.map {
          case told: Told[F, A] @unchecked => told.underlying
          case other                       => other
        }
    }

  private final class Told[F[_], A](delivery: Delivery[F, A], classify: Throwable => Throwable)(implicit
    F: MonadThrow[F],
  ) extends Delivery.Delegating[F, A, A](delivery) {
    val envelope: Envelope[A] = delivery.envelope
    override def ack: F[Unit] = delivery.ack.adaptError { case e => classify(e) }
    override def reject: F[Unit] = delivery.reject.adaptError { case e => classify(e) }
    override def release: F[Unit] = delivery.release.adaptError { case e => classify(e) }
    override def deadLetter: F[Unit] = delivery.deadLetter.adaptError { case e => classify(e) }
    override def extend(by: FiniteDuration): F[Unit] =
      delivery.extend(by).adaptError { case e => classify(e) }
  }
}
