package kots.messaging.amqp

import cats.effect.IO
import cats.effect.std.Queue
import cats.syntax.all._
import cats.effect.testkit.TestControl
import munit.CatsEffectSuite

/** Confirmations settled one at a time, a failing settle reported, not lost. */
final class AmqpConfirmDrainSuite extends CatsEffectSuite {

  private val boom = new IllegalStateException("settle failed")

  test("a failing settle reaches the port and the confirmations after it still settle, in order") {
    for {
      arrivals <- Queue.unbounded[IO, AmqpBroker.Confirmation]
      settled <- IO.ref(List.empty[Long])
      reported <- IO.ref(List.empty[Throwable])
      settle = (c: AmqpBroker.Confirmation) =>
        if (c.tag == 2L) IO.raiseError(boom) else settled.update(_ :+ c.tag)
      drain <- AmqpBroker.drained(arrivals, settle, (e: Throwable) => reported.update(_ :+ e)).start
      _ <- (1L to 4L).toList.traverse_(tag =>
        arrivals.offer(AmqpBroker.Confirmation(tag, multiple = false, Right(()))),
      )
      _ <- settled.get.iterateUntil(_.size == 3)
      _ <- drain.cancel
      done <- settled.get
      errors <- reported.get
    } yield {
      assertEquals(done, List(1L, 3L, 4L))
      assertEquals(errors, List(boom))
    }
  }

  test("a failure port that fails itself does not stop the confirmations after it") {
    TestControl
      .executeEmbed(for {
        arrivals <- Queue.unbounded[IO, AmqpBroker.Confirmation]
        settled <- IO.ref(List.empty[Long])
        last <- IO.deferred[Unit]
        settle = (c: AmqpBroker.Confirmation) =>
          if (c.tag == 2L) IO.raiseError(boom)
          else settled.update(_ :+ c.tag) *> last.complete(()).whenA(c.tag == 4L)
        drain <- AmqpBroker.drained(arrivals, settle, (_: Throwable) => IO.raiseError[Unit](boom)).start
        _ <- (1L to 4L).toList.traverse_(tag =>
          arrivals.offer(AmqpBroker.Confirmation(tag, multiple = false, Right(()))),
        )
        _ <- last.get
        _ <- drain.cancel
        done <- settled.get
      } yield done)
      .assertEquals(List(1L, 3L, 4L))
  }
}
