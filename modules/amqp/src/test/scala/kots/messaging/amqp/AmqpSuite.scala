package kots.messaging.amqp

import cats.syntax.all._
import kots.messaging.{Destination, Names}
import munit.CatsEffectSuite

import scala.concurrent.duration._

/** A suite that owns the destinations it declares and removes them. */
abstract class AmqpSuite extends CatsEffectSuite {

  override def munitIOTimeout: Duration = 180.seconds

  private val created = new java.util.concurrent.ConcurrentLinkedQueue[Destination]()

  protected def queue(name: String): Destination = {
    val destination = AmqpTestSupport.queue(name)
    created.add(destination)
    created.add(Names.destination(s"${destination.name}.delay"))
    destination
  }

  override def afterAll(): Unit = {
    val destinations = Iterator
      .continually(Option(created.poll()))
      .takeWhile(_.isDefined)
      .flatten
      .toList
    val outcome = AmqpTestSupport
      .broker()
      .use(broker => destinations.traverse_(broker.admin.delete(_)))
      .attempt
      .unsafeRunTimed(20.seconds)
    super.afterAll()
    outcome match {
      case Some(Right(_))    => ()
      case Some(Left(error)) => throw new AssertionError("cleanup failed: " + error.getMessage, error)
      case None              =>
        System.err.println(
          s"cleanup of ${destinations.size} destinations outlasted 20 seconds; left to the broker",
        )
    }
  }
}
