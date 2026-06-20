package kots.messaging

import cats.MonadThrow
import cats.syntax.all._

import scala.concurrent.duration.FiniteDuration

/** Carries the algebra from the bytes on the wire to a typed payload. */
object Transcode {

  def producer[F[_], A](underlying: Producer[F, Array[Byte]], codec: Encoder[A]): Producer[F, A] =
    new Producer[F, A] {
      def send(message: Message[A]): F[MessageId] = underlying.send(encode(message, codec))

      def sendAfter(message: Message[A], delay: FiniteDuration): F[MessageId] =
        underlying.sendAfter(encode(message, codec), delay)

      def sendBatch(messages: List[Message[A]]): F[List[Either[SendFailure, MessageId]]] =
        underlying.sendBatch(messages.map(encode(_, codec)))
    }

  /** What becomes of a payload the codec cannot read. */
  sealed trait Undecodable

  object Undecodable {

    /** The receive fails with the parse error. */
    case object Fail extends Undecodable

    /** Parked where the consumer can; else kept and `Poison` raised. */
    case object DeadLetter extends Undecodable
  }

  def consumer[F[_], A](
    underlying: Consumer[F, Array[Byte]],
    codec: Decoder[A],
    settings: ConsumerSettings,
    policy: Undecodable = Undecodable.DeadLetter,
  )(implicit F: MonadThrow[F]): Consumer[F, A] =
    new Consumer[F, A] {
      private val parks = policy == Undecodable.DeadLetter && settings.deadLetter.isDefined

      def receive: F[Option[Delivery[F, A]]] =
        F.tailRecM(()) { _ =>
          underlying.receive.flatMap {
            case None           => F.pure(Right(None))
            case Some(delivery) =>
              readable(delivery).map {
                case Some(typed) => Right(Some(typed))
                case None        => Left(())
              }
          }
        }

      def receiveBatch(max: Int): F[List[Delivery[F, A]]] =
        F.tailRecM(()) { _ =>
          underlying.receiveBatch(max).flatMap {
            case Nil   => F.pure(Right(Nil))
            case taken =>
              val decoded = taken.map(delivery => (delivery, codec.decode(delivery.envelope.message.payload)))
              decoded.collectFirst { case (_, Left(error)) => error } match {
                case Some(error) if !parks =>
                  underlying.releaseAll(decoded.collect { case (delivery, Right(_)) => delivery }) *>
                    F.raiseError(unread(error, policy))
                case _ =>
                  decoded
                    .traverse { case (delivery, result) => settle(delivery, result) }
                    .map(_.flatten)
                    .map(kept => if (kept.isEmpty) Left(()) else Right(kept))
              }
          }
        }

      def ackAll(deliveries: List[Delivery[F, A]]): F[Unit] = {
        val (wrapped, other) = split(deliveries)
        underlying.ackAll(wrapped) *> other.traverse_(_.ack)
      }

      def rejectAll(deliveries: List[Delivery[F, A]]): F[Unit] = {
        val (wrapped, other) = split(deliveries)
        underlying.rejectAll(wrapped) *> other.traverse_(_.reject)
      }

      def releaseAll(deliveries: List[Delivery[F, A]]): F[Unit] = {
        val (wrapped, other) = split(deliveries)
        underlying.releaseAll(wrapped) *> other.traverse_(_.release)
      }

      def extendAll(deliveries: List[Delivery[F, A]], by: FiniteDuration): F[Unit] = {
        val (wrapped, other) = split(deliveries)
        underlying.extendAll(wrapped, by) *> other.traverse_(_.extend(by))
      }

      private def split(
        deliveries: List[Delivery[F, A]],
      ): (List[Delivery[F, Array[Byte]]], List[Delivery[F, A]]) =
        deliveries.foldRight((List.empty[Delivery[F, Array[Byte]]], List.empty[Delivery[F, A]])) {
          case (typed: Typed[F, A], (wrapped, other)) => (typed.underlying :: wrapped, other)
          case (delivery, (wrapped, other))           => (wrapped, delivery :: other)
        }

      private def readable(delivery: Delivery[F, Array[Byte]]): F[Option[Delivery[F, A]]] =
        settle(delivery, codec.decode(delivery.envelope.message.payload))

      private def settle(
        delivery: Delivery[F, Array[Byte]],
        result: Either[CodecError, A],
      ): F[Option[Delivery[F, A]]] =
        result match {
          case Right(payload) =>
            F.pure(Some(typed(delivery, delivery.envelope.message.as(payload))))
          case Left(error) =>
            if (parks) delivery.deadLetter.as(None) else F.raiseError(unread(error, policy))
        }
    }

  def broker[F[_], A](
    underlying: Broker[F, Array[Byte]],
    codec: Codec[A],
    policy: Undecodable = Undecodable.DeadLetter,
  )(implicit F: MonadThrow[F]): Broker[F, A] =
    new Broker[F, A] {
      val capabilities: Capabilities = underlying.capabilities

      val admin: Admin[F] = underlying.admin

      val events: BrokerEvents[F] = underlying.events

      def producer(destination: Destination): cats.effect.kernel.Resource[F, Producer[F, A]] =
        underlying.producer(destination).map(Transcode.producer(_, codec))

      def consumer(
        destination: Destination,
        settings: ConsumerSettings,
      ): cats.effect.kernel.Resource[F, Consumer[F, A]] =
        underlying.consumer(destination, settings).map(Transcode.consumer(_, codec, settings, policy))
    }

  private def unread(error: CodecError, policy: Undecodable): Throwable =
    if (policy == Undecodable.Fail) error else MqError.Poison(error.description, Some(error))

  private def encode[A](message: Message[A], codec: Encoder[A]): Message[Array[Byte]] =
    message.as(codec.encode(message.payload))

  private def typed[F[_], A](
    underlying: Delivery[F, Array[Byte]],
    message: Message[A],
  ): Delivery[F, A] = new Typed(underlying, message)

  private final class Typed[F[_], A](
    underlying: Delivery[F, Array[Byte]],
    message: Message[A],
  ) extends Delivery.Delegating[F, Array[Byte], A](underlying) {
    val envelope: Envelope[A] =
      Envelope(
        underlying.envelope.id,
        message,
        underlying.envelope.attempt,
        underlying.envelope.redelivered,
      )
  }
}
