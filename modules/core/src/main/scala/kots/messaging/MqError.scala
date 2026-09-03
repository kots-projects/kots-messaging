package kots.messaging

/** A failure told by what the caller can do about it; carries no payload contents. */
sealed abstract class MqError(val reason: String, cause: Throwable) extends RuntimeException(reason, cause)

object MqError {

  /** A hiccup that may pass: the same call can be tried again. */
  final case class Transient(override val reason: String, cause: Option[Throwable] = None)
      extends MqError(reason, cause.orNull)

  /** The broker or its policy refused the call; a retry does not change that at once. */
  final case class Refused(override val reason: String, cause: Option[Throwable] = None)
      extends MqError(reason, cause.orNull)

  /** A message that will never be read, however often it is delivered. */
  final case class Poison(override val reason: String, cause: Option[Throwable] = None)
      extends MqError(reason, cause.orNull)

  /** The resource the call used is closed. */
  final case class Closed(override val reason: String, cause: Option[Throwable] = None)
      extends MqError(reason, cause.orNull)

  /** The adapter does not offer what was asked. */
  final case class Unsupported(override val reason: String, cause: Option[Throwable] = None)
      extends MqError(reason, cause.orNull)

  /** What a failure of a handler does to its delivery, by kind. */
  val settlement: Throwable => Settlement = {
    case _: Poison                               => Settlement.DeadLetter
    case _: Closed | _: Refused | _: Unsupported => Settlement.Release
    case _                                       => Settlement.Retry
  }
}
