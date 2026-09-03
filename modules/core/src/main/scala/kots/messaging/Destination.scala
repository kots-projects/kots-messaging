package kots.messaging

/** Name a producer publishes to and a consumer reads from; never blank. */
sealed abstract case class Destination(name: String)

/** Refusal of a destination name. */
final case class DestinationError(description: String) extends RuntimeException(description)

object Destination {

  /** A destination of a name with at least one non-blank character. */
  def parse(name: String): Either[DestinationError, Destination] =
    Either.cond(name.trim.nonEmpty, new Destination(name) {}, DestinationError("destination name is blank"))
}
