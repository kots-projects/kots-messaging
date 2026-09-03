package kots.messaging

import cats.~>

import scala.concurrent.duration.FiniteDuration

/** Received message together with the effects that settle it. */
trait Delivery[F[_], A] {
  def envelope: Envelope[A]
  def ack: F[Unit]
  def reject: F[Unit]
  def release: F[Unit]
  def deadLetter: F[Unit]
  def extend(by: FiniteDuration): F[Unit]
}

object Delivery {

  /** A delivery that passes every settlement to another; subclasses change some. */
  abstract class Delegating[F[_], A, B](underlying: Delivery[F, A]) extends Delivery[F, B] {
    def ack: F[Unit] = underlying.ack
    def reject: F[Unit] = underlying.reject
    def release: F[Unit] = underlying.release
    def deadLetter: F[Unit] = underlying.deadLetter
    def extend(by: FiniteDuration): F[Unit] = underlying.extend(by)
  }

  /** The same delivery with each settlement run through a natural transformation. */
  def mapK[F[_], G[_], A](delivery: Delivery[F, A])(fk: F ~> G): Delivery[G, A] =
    new Delivery[G, A] {
      val envelope: Envelope[A] = delivery.envelope
      def ack: G[Unit] = fk(delivery.ack)
      def reject: G[Unit] = fk(delivery.reject)
      def release: G[Unit] = fk(delivery.release)
      def deadLetter: G[Unit] = fk(delivery.deadLetter)
      def extend(by: FiniteDuration): G[Unit] = fk(delivery.extend(by))
    }
}
