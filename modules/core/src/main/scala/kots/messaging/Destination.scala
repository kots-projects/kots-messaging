package kots.messaging

/** Name a producer publishes to and a consumer reads from; never blank. */
sealed abstract case class Destination(name: String, exchange: Option[String])

/** Refusal of a destination name. */
final case class DestinationError(description: String) extends RuntimeException(description)

object Destination {

  /** A destination of a name with at least one non-blank character. */
  def parse(name: String): Either[DestinationError, Destination] =
    Either.cond(
      name.trim.nonEmpty,
      new Destination(name, None) {},
      DestinationError("destination name is blank"),
    )

  /** A routing key published through a named exchange, where the broker has exchanges. */
  def on(exchange: String, routingKey: String): Either[DestinationError, Destination] =
    Either.cond(
      exchange.trim.nonEmpty && routingKey.trim.nonEmpty,
      new Destination(routingKey, Some(exchange)) {},
      DestinationError("exchange and routing key must not be blank"),
    )
}
