package kots.messaging.amqp

import cats.effect.IO
import cats.effect.kernel.Resource
import kots.messaging._

/** The undecodable contract, held live by an AMQP broker. */
final class AmqpUndecodableSuite extends UndecodableContract {
  def bytes: Resource[IO, Broker[IO, Array[Byte]]] =
    AmqpBroker.bytes[IO](AmqpSettings.local(AmqpTestSupport.uri), Entropy.system[IO])
}
