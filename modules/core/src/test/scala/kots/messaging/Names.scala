package kots.messaging

/** Test destinations written as literals. */
object Names {

  def destination(name: String): Destination =
    Destination.parse(name).fold(error => throw error, identity)
}
