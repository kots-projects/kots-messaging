package kots.messaging.kafka

import cats.effect.IO
import cats.effect.kernel.Resource
import kots.messaging._

/** The undecodable contract, held live by a Kafka broker. */
final class KafkaUndecodableSuite extends UndecodableContract {
  def bytes: Resource[IO, Broker[IO, Array[Byte]]] =
    KafkaBroker.bytes[IO](KafkaTestSupport.settings("undecodable"), Entropy.system[IO])
}
