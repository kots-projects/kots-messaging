package kots.messaging.jms

import cats.effect.IO
import jakarta.jms.{Connection, ConnectionFactory, ExceptionListener, JMSException}
import kots.messaging._
import munit.CatsEffectSuite

import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration._

final class JmsConnectionFailureSuite extends CatsEffectSuite {

  override def munitIOTimeout: Duration = 120.seconds

  private final class Spy(real: ConnectionFactory) {
    val listener = new AtomicReference[Option[ExceptionListener]](None)

    val factory: ConnectionFactory =
      new ConnectionFactory {
        def createConnection(): Connection = spied(real.createConnection())
        def createConnection(user: String, password: String): Connection =
          spied(real.createConnection(user, password))
        def createContext() = real.createContext()
        def createContext(user: String, password: String) = real.createContext(user, password)
        def createContext(user: String, password: String, sessionMode: Int) =
          real.createContext(user, password, sessionMode)
        def createContext(sessionMode: Int) = real.createContext(sessionMode)
      }

    private def spied(connection: Connection): Connection =
      Proxy
        .newProxyInstance(
          getClass.getClassLoader,
          Array(classOf[Connection]),
          new InvocationHandler {
            def invoke(proxy: Any, method: Method, args: Array[AnyRef]): AnyRef = {
              if (method.getName == "setExceptionListener")
                listener.set(Option(args(0).asInstanceOf[ExceptionListener]))
              try method.invoke(connection, Option(args).getOrElse(Array.empty[AnyRef]): _*)
              catch { case e: InvocationTargetException => throw e.getCause }
            }
          },
        )
        .asInstanceOf[Connection]
  }

  test("a connection failure the provider reports makes the consumer fail with a closed error") {
    val spy = new Spy(JmsTestSupport.activeMqFactory)
    val destination = JmsTestSupport.queue("connection-failure")
    JmsTestSupport.broker(spy.factory, JmsTestSupport.activeMqSettings).use { broker =>
      broker.consumer(destination, JmsTestSupport.settingsWithoutBackoff).use { consumer =>
        for {
          quiet <- consumer.receive
          _ <- IO(spy.listener.get.foreach(_.onException(new JMSException("connection lost"))))
          result <- CapabilityChecks.failsWithin(consumer, 30.seconds)
        } yield {
          assertEquals(quiet, None)
          assert(spy.listener.get.isDefined, "the adapter never installed an exception listener")
          assert(result.exists(_.isInstanceOf[MqError.Closed]), result.toString)
        }
      }
    }
  }
}
