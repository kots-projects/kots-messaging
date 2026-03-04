package kots.messaging.sqs

import cats.effect.IO
import cats.effect.kernel.Resource
import kots.messaging._

import scala.concurrent.duration._

object SqsTestSupport {

  /** The service named by SQS_ENDPOINT, else one started in this process. */
  lazy val endpoint: String =
    sys.env.getOrElse(
      "SQS_ENDPOINT", {
        val server = org.elasticmq.rest.sqs.SQSRestServerBuilder
          .withPort(0)
          .withInterface("127.0.0.1")
          .start()
        val started = server.waitUntilStarted()
        s"http://127.0.0.1:${started.localAddress.getPort}"
      },
    )

  val nonce: String = java.lang.Long.toHexString(System.nanoTime())

  def settings: SqsSettings = SqsSettings.local(endpoint).withWaitTime(Duration.Zero).withHeaderNames(Set("trace"))

  def broker: Resource[IO, Broker[IO, String]] =
    SqsBroker.bytes[IO](settings, Entropy.system[IO]).map(Transcode.broker(_, Codec.utf8))

  def queue(name: String): Destination = Names.destination(s"$name-$nonce")

  val settingsWithoutBackoff: ConsumerSettings =
    ConsumerSettings.default.withBackoff(Backoff.none).withLease(5.seconds)
}
