package kots.messaging

import cats.effect.kernel.{Deferred, Ref, Resource, Temporal}
import cats.effect.std.{Queue, Supervisor}
import cats.syntax.all._

import scala.concurrent.duration.{Duration, FiniteDuration}

/** Gathers what callers publish one at a time into batches for the broker. */
object BatchingProducer {

  def resource[F[_], A](
    producer: Producer[F, A],
    settings: ProducerSettings,
    entropy: Entropy[F],
  )(implicit F: Temporal[F]): Resource[F, Producer[F, A]] =
    for {
      queue <- Resource.eval(
        Queue.bounded[F, Entry[F, A]](settings.batchSize * settings.parallelism),
      )
      pending <- Resource.eval(F.ref(Pending.open[F]))
      supervisor <- Supervisor[F]
      gathering = new Gathering[F, A](producer, settings, entropy, queue, supervisor)
      _ <- Resource.eval(
        List.range(0, settings.parallelism).traverse_(_ => supervisor.supervise(gathering.loop)),
      )
      _ <- Resource.onFinalize(closing(pending))
    } yield new Batching[F, A](producer, queue, pending)

  private type Outcome[F[_]] = Deferred[F, Either[SendFailure, MessageId]]

  private[messaging] final case class Entry[F[_], A](
    id: Long,
    message: Message[A],
    attempt: Int,
    outcome: Outcome[F],
  )

  private final case class Pending[F[_]](closed: Boolean, next: Long, held: Map[Long, Outcome[F]])

  private object Pending {
    def open[F[_]]: Pending[F] = Pending(closed = false, 0L, Map.empty)
  }

  private val closedFailure: SendFailure =
    SendFailure.of(new IllegalStateException("the producer is closed"))

  private def closing[F[_]](pending: Ref[F, Pending[F]])(implicit F: Temporal[F]): F[Unit] =
    pending
      .getAndUpdate(_.copy(closed = true))
      .flatMap(_.held.values.toList.traverse_(_.complete(Left(closedFailure)).void))

  private final class Batching[F[_], A](
    producer: Producer[F, A],
    queue: Queue[F, Entry[F, A]],
    pending: Ref[F, Pending[F]],
  )(implicit F: Temporal[F])
      extends Producer[F, A] {

    def send(message: Message[A]): F[MessageId] =
      awaited(offer(message)).flatMap {
        case Right(id)     => F.pure(id)
        case Left(failure) => F.raiseError[MessageId](SendRefused(failure))
      }

    def sendAfter(message: Message[A], delay: FiniteDuration): F[MessageId] =
      producer.sendAfter(message, delay)

    def sendBatch(messages: List[Message[A]]): F[List[Either[SendFailure, MessageId]]] =
      messages.traverse(offer).flatMap(_.traverse(entry => awaited(F.pure(entry))))

    private def awaited(entry: F[Entry[F, A]]): F[Either[SendFailure, MessageId]] =
      entry.flatMap(taken =>
        F.guarantee(
          taken.outcome.get,
          pending.update(current => current.copy(held = current.held - taken.id)),
        ),
      )

    private def offer(message: Message[A]): F[Entry[F, A]] =
      F.deferred[Either[SendFailure, MessageId]].flatMap { outcome =>
        pending
          .modify { current =>
            val entry = Entry(current.next, message, 1, outcome)
            if (current.closed) (current, (entry, false))
            else
              (
                current.copy(next = current.next + 1, held = current.held + (entry.id -> outcome)),
                (entry, true),
              )
          }
          .flatMap {
            case (entry, true)  => queue.offer(entry).as(entry)
            case (entry, false) => outcome.complete(Left(closedFailure)).as(entry)
          }
      }
  }

  private final class Gathering[F[_], A](
    producer: Producer[F, A],
    settings: ProducerSettings,
    entropy: Entropy[F],
    queue: Queue[F, Entry[F, A]],
    supervisor: Supervisor[F],
  )(implicit F: Temporal[F]) {

    val loop: F[Unit] = step.foreverM[Unit]

    private def step: F[Unit] =
      for {
        first <- queue.take
        now <- F.monotonic
        batch <- gather(List(first), now + settings.linger)
        _ <- dispatch(batch)
      } yield ()

    private def gather(taken: List[Entry[F, A]], deadline: FiniteDuration): F[List[Entry[F, A]]] =
      if (taken.size >= settings.batchSize) F.pure(taken.reverse)
      else
        F.monotonic.flatMap { now =>
          val left = deadline - now
          if (left <= Duration.Zero) F.pure(taken.reverse)
          else
            F.timeoutTo(queue.take.map(Option(_)), left, F.pure(Option.empty[Entry[F, A]]))
              .flatMap {
                case Some(entry) => gather(entry :: taken, deadline)
                case None        => F.pure(taken.reverse)
              }
        }

    private def dispatch(batch: List[Entry[F, A]]): F[Unit] =
      producer.sendBatch(batch.map(_.message)).attempt.flatMap {
        case Right(outcomes) =>
          batch.zip(outcomes).traverse_ { case (entry, outcome) => settle(entry, outcome) }
        case Left(error) =>
          batch.traverse_(_.outcome.complete(Left(SendFailure.of(error))).void)
      }

    private def settle(entry: Entry[F, A], outcome: Either[SendFailure, MessageId]): F[Unit] =
      outcome match {
        case Right(id) => entry.outcome.complete(Right(id)).void
        case Left(failure) if failure.recoverable && entry.attempt < settings.maxAttempts =>
          entropy.nextDouble.flatMap { sample =>
            supervisor
              .supervise(
                F.sleep(settings.backoff.delay(entry.attempt, sample)) *>
                  queue.offer(entry.copy(attempt = entry.attempt + 1)),
              )
              .void
          }
        case Left(failure) => entry.outcome.complete(Left(failure)).void
      }
  }
}

/** Raised when a single publish through a batching producer was refused. */
final case class SendRefused(failure: SendFailure)
    extends RuntimeException(s"${failure.code}: ${failure.description}")
