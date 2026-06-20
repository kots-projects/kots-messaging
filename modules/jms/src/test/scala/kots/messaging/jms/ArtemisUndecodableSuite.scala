package kots.messaging.jms

import cats.effect.IO
import cats.effect.kernel.Resource
import kots.messaging._

/** The undecodable contract, held live by a JMS broker. */
final class ArtemisUndecodableSuite extends UndecodableContract {
  def bytes: Resource[IO, Broker[IO, Array[Byte]]] =
    JmsBroker.bytes[IO](JmsTestSupport.artemisFactory, JmsTestSupport.artemisSettings, Entropy.system[IO])
}
