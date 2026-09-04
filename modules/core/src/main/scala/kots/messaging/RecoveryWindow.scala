package kots.messaging

import scala.concurrent.duration.FiniteDuration

/** Recoveries inside a window, told as one condition however often they came. */
final case class RecoveryWindow(times: Vector[FiniteDuration]) {

  def record(at: FiniteDuration): RecoveryWindow = RecoveryWindow(times :+ at)

  def report(now: FiniteDuration, window: FiniteDuration): Option[String] = {
    val within = times.filter(at => now - at <= window)
    Option.when(within.nonEmpty) {
      val count = within.size
      s"the connection recovered $count ${if (count == 1) "time" else "times"} in the last ${window.toSeconds} seconds"
    }
  }
}

object RecoveryWindow {
  val empty: RecoveryWindow = RecoveryWindow(Vector.empty)
}
