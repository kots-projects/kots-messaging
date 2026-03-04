package kots.messaging

import munit.FunSuite

import scala.concurrent.duration._

final class RecoveryWindowSuite extends FunSuite {

  private val window = 30.seconds

  test("no recovery is no condition") {
    assertEquals(RecoveryWindow.empty.report(10.seconds, window), None)
  }

  test("one recovery inside the window is one condition") {
    val state = RecoveryWindow.empty.record(5.seconds)
    assert(state.report(10.seconds, window).exists(_.contains("1 time")))
  }

  test("a storm of recoveries reads as one condition with its count") {
    val state = (1 to 7).foldLeft(RecoveryWindow.empty)((acc, n) => acc.record(n.seconds))
    val report = state.report(8.seconds, window)
    assert(report.exists(_.contains("7 times")), report.toString)
  }

  test("the condition ends when the window has passed since the last recovery") {
    val state = RecoveryWindow.empty.record(5.seconds).record(6.seconds)
    assertEquals(state.report(6.seconds + window + 1.second, window), None)
  }

  test("old recoveries fall out of the count") {
    val state = RecoveryWindow.empty.record(1.second).record(100.seconds)
    val report = state.report(101.seconds, window)
    assert(report.exists(_.contains("1 time")), report.toString)
  }

  test("a quiet broker reports no recovery") {
    import cats.Id
    assertEquals(BrokerEvents.quiet[Id].recovering, None)
  }
}
