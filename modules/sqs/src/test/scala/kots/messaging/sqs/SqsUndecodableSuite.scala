package kots.messaging.sqs

import cats.effect.IO
import cats.effect.kernel.Resource
import kots.messaging._

/** The undecodable contract, held live by an SQS-compatible queue. */
final class SqsUndecodableSuite extends UndecodableContract {
  def bytes: Resource[IO, Broker[IO, Array[Byte]]] =
    SqsBroker.bytes[IO](SqsTestSupport.settings, Entropy.system[IO])
}
