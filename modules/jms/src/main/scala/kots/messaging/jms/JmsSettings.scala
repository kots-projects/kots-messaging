package kots.messaging.jms

import jakarta.jms.Session

import scala.concurrent.duration._

/** How a session acknowledges and what the provider honours. */
final case class JmsSettings(
  acknowledgeMode: Int,
  receiveTimeout: FiniteDuration,
  prioritySupported: Boolean,
  delaySupported: Boolean,
  cumulativeAcknowledge: Boolean = false,
) {
  /** Accepts the standard mode whose acknowledge settles every delivery received before it. */
  def withCumulativeAcknowledge(allowed: Boolean): JmsSettings = copy(cumulativeAcknowledge = allowed)
  def withDelaySupported(supported: Boolean): JmsSettings = copy(delaySupported = supported)
  def withAcknowledgeMode(mode: Int): JmsSettings = copy(acknowledgeMode = mode)
  def withReceiveTimeout(timeout: FiniteDuration): JmsSettings = copy(receiveTimeout = timeout)
  def withPrioritySupported(supported: Boolean): JmsSettings = copy(prioritySupported = supported)
}

/** Raised when the provider reported that the connection a consumer reads on failed. */
final case class JmsConnectionFailed(destination: String, cause: Throwable)
  extends RuntimeException(s"the connection serving $destination failed: ${cause.getMessage}", cause)

/** Raised when a consumer is used after its session has closed. */
final case class JmsConsumerClosed(destination: String)
  extends RuntimeException(s"the consumer of $destination is closed")

object JmsSettings {

  val default: JmsSettings =
    JmsSettings(
      Session.CLIENT_ACKNOWLEDGE,
      200.millis,
      prioritySupported = false,
      delaySupported = false,
    )
}
