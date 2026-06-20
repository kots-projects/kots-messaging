package kots.messaging.mem

import cats.effect.IO
import cats.effect.kernel.Resource
import kots.messaging._

/** The undecodable contract, held by the in-memory broker. */
final class MemUndecodableSuite extends UndecodableContract {
  def bytes: Resource[IO, Broker[IO, Array[Byte]]] =
    Resource.eval(MemBroker.create[IO, Array[Byte]](Entropy.const[IO](1.0)))
}
