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

  /** Completes when the delivery can no longer be settled, for instance after a reconnect; none when it
    * cannot be lost.
    */
  def lost: Option[F[Unit]]
}

object Delivery {

  /** A delivery that passes every settlement to another; subclasses change some. */
  abstract class Delegating[F[_], A, B](val underlying: Delivery[F, A]) extends Delivery[F, B] {
    def ack: F[Unit] = underlying.ack
    def reject: F[Unit] = underlying.reject
    def release: F[Unit] = underlying.release
    def deadLetter: F[Unit] = underlying.deadLetter
    def extend(by: FiniteDuration): F[Unit] = underlying.extend(by)
    def lost: Option[F[Unit]] = underlying.lost
  }

  /** A delivery whose settlements run through a natural transformation. */
  final class Mapped[F[_], G[_], A](val underlying: Delivery[F, A], fk: F ~> G) extends Delivery[G, A] {
    val envelope: Envelope[A] = underlying.envelope
    def ack: G[Unit] = fk(underlying.ack)
    def reject: G[Unit] = fk(underlying.reject)
    def release: G[Unit] = fk(underlying.release)
    def deadLetter: G[Unit] = fk(underlying.deadLetter)
    def extend(by: FiniteDuration): G[Unit] = fk(underlying.extend(by))
    def lost: Option[G[Unit]] = underlying.lost.map(signal => fk(signal))
  }

  /** The same delivery with each settlement run through a natural transformation. */
  def mapK[F[_], G[_], A](delivery: Delivery[F, A])(fk: F ~> G): Delivery[G, A] =
    new Mapped(delivery, fk)
}
