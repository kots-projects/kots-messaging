package kots.messaging.sqs

import scala.concurrent.duration._

/** Where the service is, how long a receive polls, whether queues are made. */
final case class SqsSettings(
  endpoint: Option[String],
  region: String,
  accessKey: String,
  secretKey: String,
  waitTime: FiniteDuration,
  createIfMissing: Boolean,
  headerNames: Set[String] = Set.empty,
) {
  def withWaitTime(timeout: FiniteDuration): SqsSettings = copy(waitTime = timeout)
  def withCreateIfMissing(create: Boolean): SqsSettings = copy(createIfMissing = create)

  /** The headers a caller reads; only these are requested besides the adapter's own. */
  def withHeaderNames(names: Set[String]): SqsSettings = copy(headerNames = names)
}

object SqsSettings {

  def local(endpoint: String): SqsSettings =
    SqsSettings(Some(endpoint), "elasticmq", "x", "x", 1.second, createIfMissing = true)
}
