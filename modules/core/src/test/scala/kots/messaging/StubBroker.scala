package kots.messaging

import cats.effect.kernel.{Resource, Temporal}
import cats.syntax.all._

import scala.concurrent.duration.FiniteDuration

/** Smallest broker the core can test its own wrappers against. */
object StubBroker {

  /** What a caller asked the broker to do. */
  sealed trait Call
  object Call {
    final case class Ack(id: MessageId) extends Call
    final case class AckAll(ids: List[MessageId]) extends Call
    final case class Reject(id: MessageId) extends Call
    final case class Release(id: MessageId) extends Call
    final case class RejectAll(ids: List[MessageId]) extends Call
    final case class ReleaseAll(ids: List[MessageId]) extends Call
    final case class DeadLetter(id: MessageId) extends Call
    final case class Extend(id: MessageId, by: FiniteDuration) extends Call
    final case class ExtendAll(ids: List[MessageId], by: FiniteDuration) extends Call
  }

  /** The stub, with the calls it received and the messages it parked. */
  trait Recording[F[_], A] extends Broker[F, A] {
    def calls: F[List[Call]]
    def parked: F[List[Envelope[A]]]
  }

  private final case class Held[A](envelope: Envelope[A], lapsesAt: FiniteDuration)

  private final case class State[A](
    queue: Vector[Envelope[A]],
    published: Long,
    held: Map[MessageId, Held[A]],
    parked: Vector[Envelope[A]],
    calls: Vector[Call],
  ) {
    def withCall(call: Call): State[A] = copy(calls = calls :+ call)
  }

  def create[F[_], A](declared: Capabilities)(implicit F: Temporal[F]): F[Recording[F, A]] =
    F.ref(State[A](Vector.empty, 0L, Map.empty, Vector.empty, Vector.empty))
      .map(state =>
        new Recording[F, A] {

          val capabilities: Capabilities = declared

          val events: BrokerEvents[F] = BrokerEvents.quiet[F]

          val calls: F[List[Call]] = state.get.map(_.calls.toList)

          val parked: F[List[Envelope[A]]] = state.get.map(_.parked.toList)

          val admin: Admin[F] = new Admin[F] {
            def depth(destination: Destination): F[Option[Long]] =
              state.get.map(current => Some(current.queue.size.toLong))

            def declare(destination: Destination): F[Unit] = F.unit

            def purge(destination: Destination): F[Option[Long]] =
              state.modify(current => (current.copy(queue = Vector.empty), Some(current.queue.size.toLong)))

            def delete(destination: Destination): F[Unit] =
              state.update(_.copy(queue = Vector.empty))
          }

          def producer(destination: Destination): Resource[F, Producer[F, A]] =
            Resource.pure(new Producer[F, A] {
              def send(message: Message[A]): F[MessageId] =
                state.modify { current =>
                  val id = MessageId((current.published + 1).toString)
                  val envelope = Envelope(id, message, 1, redelivered = false)
                  (current.copy(queue = current.queue :+ envelope, published = current.published + 1), id)
                }

              def sendAfter(message: Message[A], delay: FiniteDuration): F[MessageId] =
                if (declared.has(Capability.Delay)) send(message)
                else F.raiseError(CapabilityUnsupported(Capability.Delay))

              def sendBatch(
                messages: List[Message[A]],
              ): F[List[Either[SendFailure, MessageId]]] =
                messages.traverse(message => send(message).attempt.map(_.leftMap(SendFailure.of)))
            })

          def consumer(
            destination: Destination,
            settings: ConsumerSettings,
          ): Resource[F, Consumer[F, A]] =
            Resource.pure(new Consumer[F, A] {

              def receive: F[Option[Delivery[F, A]]] =
                receiveBatch(1).map(_.headOption)

              def receiveBatch(max: Int): F[List[Delivery[F, A]]] =
                F.monotonic.flatMap { now =>
                  state
                    .modify { current =>
                      val (lapsed, live) = current.held.partition { case (_, held) => held.lapsesAt <= now }
                      val returned = lapsed.values.map(_.envelope).map(returning).toVector
                      val room = (settings.prefetch - live.size) max 0
                      val taken = (current.queue ++ returned).take((max max 0) min room)
                      val rest = (current.queue ++ returned).drop(taken.size)
                      val holding = taken.map(envelope => envelope.id -> Held(envelope, now + settings.lease))
                      (current.copy(queue = rest, held = live ++ holding), taken.toList)
                    }
                    .map(_.map(delivery(_, settings)))
                }

              def ackAll(deliveries: List[Delivery[F, A]]): F[Unit] = {
                val ids = deliveries.map(_.envelope.id)
                state.update(current =>
                  current.copy(held = current.held -- ids, calls = current.calls :+ Call.AckAll(ids)),
                )
              }

              def rejectAll(deliveries: List[Delivery[F, A]]): F[Unit] = {
                val ids = deliveries.map(_.envelope)
                state.update(current =>
                  ids
                    .foldLeft(current)((next, envelope) => rejected(next, envelope, settings))
                    .withCall(Call.RejectAll(ids.map(_.id))),
                )
              }

              def releaseAll(deliveries: List[Delivery[F, A]]): F[Unit] = {
                val envelopes = deliveries.map(_.envelope)
                state.update(current =>
                  envelopes
                    .foldLeft(current)((next, envelope) => released(next, envelope))
                    .withCall(Call.ReleaseAll(envelopes.map(_.id))),
                )
              }

              def extendAll(deliveries: List[Delivery[F, A]], by: FiniteDuration): F[Unit] = {
                val ids = deliveries.map(_.envelope.id)
                state.update(current =>
                  current.copy(
                    held = current.held.map { case (id, held) =>
                      id -> (if (ids.contains(id)) held.copy(lapsesAt = held.lapsesAt + by) else held)
                    },
                    calls = current.calls :+ Call.ExtendAll(ids, by),
                  ),
                )
              }
            })

          private def rejected(
            current: State[A],
            taken: Envelope[A],
            settings: ConsumerSettings,
          ): State[A] = {
            val settled = current.copy(held = current.held - taken.id)
            if (taken.attempt >= settings.maxAttempts) settled.copy(parked = settled.parked :+ taken)
            else settled.copy(queue = settled.queue :+ returning(taken))
          }

          private def released(current: State[A], taken: Envelope[A]): State[A] =
            current.copy(held = current.held - taken.id, queue = current.queue :+ taken)

          private def returning(envelope: Envelope[A]): Envelope[A] =
            envelope.copy(attempt = envelope.attempt + 1, redelivered = true)

          private def delivery(taken: Envelope[A], settings: ConsumerSettings): Delivery[F, A] =
            new Delivery[F, A] {
              val envelope: Envelope[A] = taken
              val ack: F[Unit] =
                state.update(current =>
                  current.copy(held = current.held - taken.id, calls = current.calls :+ Call.Ack(taken.id)),
                )
              val reject: F[Unit] =
                state.update(current => rejected(current, taken, settings).withCall(Call.Reject(taken.id)))
              val release: F[Unit] =
                state.update(current => released(current, taken).withCall(Call.Release(taken.id)))
              val deadLetter: F[Unit] =
                state.update(current =>
                  current.copy(
                    held = current.held - taken.id,
                    parked = current.parked :+ taken,
                    calls = current.calls :+ Call.DeadLetter(taken.id),
                  ),
                )
              val lost: Option[F[Unit]] = None
              def extend(by: FiniteDuration): F[Unit] =
                state.update(current =>
                  current.copy(
                    held = current.held
                      .updatedWith(taken.id)(_.map(held => held.copy(lapsesAt = held.lapsesAt + by))),
                    calls = current.calls :+ Call.Extend(taken.id, by),
                  ),
                )
            }
        },
      )
}
