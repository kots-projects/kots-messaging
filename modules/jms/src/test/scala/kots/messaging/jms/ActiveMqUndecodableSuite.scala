package kots.messaging.jms

import cats.effect.IO
import cats.effect.kernel.Resource
import kots.messaging._

/** The undecodable contract, held live by a JMS broker. */
final class ActiveMqUndecodableSuite extends UndecodableContract {
  def bytes: Resource[IO, Broker[IO, Array[Byte]]] =
    JmsBroker.bytes[IO](JmsTestSupport.activeMqFactory, JmsTestSupport.activeMqSettings, Entropy.system[IO])
}
