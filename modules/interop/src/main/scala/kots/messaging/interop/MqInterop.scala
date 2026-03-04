package kots.messaging.interop

import cats.effect.kernel.{MonadCancel, Resource}
import cats.syntax.all._
import cats.~>
import kots.messaging._

import scala.concurrent.duration.FiniteDuration

/** Views a broker through another effect via a natural transformation. */
object MqInterop {

  def mapK[F[_], G[_], A](broker: Broker[F, A])(fk: F ~> G)(implicit
    F: MonadCancel[F, Throwable],
    G: MonadCancel[G, Throwable],
  ): Broker[G, A] =
    new Broker[G, A] {

      val capabilities: Capabilities = broker.capabilities

      val events: BrokerEvents[G] = new BrokerEvents[G] {
        val blocked: G[Option[String]] = fk(broker.events.blocked)
        val recovering: G[Option[String]] = fk(broker.events.recovering)
      }

      val admin: Admin[G] = new Admin[G] {
        def depth(destination: Destination): G[Option[Long]] = fk(broker.admin.depth(destination))
        def declare(destination: Destination): G[Unit] = fk(broker.admin.declare(destination))
        def purge(destination: Destination): G[Option[Long]] = fk(broker.admin.purge(destination))
        def delete(destination: Destination): G[Unit] = fk(broker.admin.delete(destination))
      }

      def producer(destination: Destination): Resource[G, Producer[G, A]] =
        broker.producer(destination).mapK(fk).map(producerK(_)(fk))

      def consumer(
        destination: Destination,
        settings: ConsumerSettings,
      ): Resource[G, Consumer[G, A]] =
        broker.consumer(destination, settings).mapK(fk).map(consumerK(_)(fk))
    }

  def producerK[F[_], G[_], A](producer: Producer[F, A])(fk: F ~> G): Producer[G, A] =
    new Producer[G, A] {
      def send(message: Message[A]): G[MessageId] = fk(producer.send(message))

      def sendAfter(message: Message[A], delay: FiniteDuration): G[MessageId] =
        fk(producer.sendAfter(message, delay))

      def sendBatch(messages: List[Message[A]]): G[List[Either[SendFailure, MessageId]]] =
        fk(producer.sendBatch(messages))
    }

  def consumerK[F[_], G[_], A](consumer: Consumer[F, A])(fk: F ~> G)(implicit
    G: cats.Applicative[G],
  ): Consumer[G, A] =
    new Consumer[G, A] {
      def receive: G[Option[Delivery[G, A]]] =
        fk(consumer.receive).map(_.map(deliveryK(_)(fk)))

      def receiveBatch(max: Int): G[List[Delivery[G, A]]] =
        fk(consumer.receiveBatch(max)).map(_.map(deliveryK(_)(fk)))

      def ackAll(deliveries: List[Delivery[G, A]]): G[Unit] = {
        val (mapped, others) = split(deliveries)
        fk(consumer.ackAll(mapped)) *> others.traverse_(_.ack)
      }

      def rejectAll(deliveries: List[Delivery[G, A]]): G[Unit] = {
        val (mapped, others) = split(deliveries)
        fk(consumer.rejectAll(mapped)) *> others.traverse_(_.reject)
      }

      def releaseAll(deliveries: List[Delivery[G, A]]): G[Unit] = {
        val (mapped, others) = split(deliveries)
        fk(consumer.releaseAll(mapped)) *> others.traverse_(_.release)
      }

      def extendAll(deliveries: List[Delivery[G, A]], by: FiniteDuration): G[Unit] = {
        val (mapped, others) = split(deliveries)
        fk(consumer.extendAll(mapped, by)) *> others.traverse_(_.extend(by))
      }

      private def split(
        deliveries: List[Delivery[G, A]],
      ): (List[Delivery[F, A]], List[Delivery[G, A]]) =
        deliveries.partitionMap {
          case delivery: Delivery.Mapped[F, G, A] @unchecked => Left(delivery.underlying)
          case other                                         => Right(other)
        }
    }

  def deliveryK[F[_], G[_], A](delivery: Delivery[F, A])(fk: F ~> G): Delivery[G, A] =
    Delivery.mapK(delivery)(fk)
}
