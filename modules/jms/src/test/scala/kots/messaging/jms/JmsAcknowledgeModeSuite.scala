package kots.messaging.jms

import cats.effect.IO
import jakarta.jms.{ConnectionFactory, Session}
import kots.messaging._
import munit.CatsEffectSuite

final class JmsAcknowledgeModeSuite extends CatsEffectSuite {

  private val untouched: ConnectionFactory =
    new ConnectionFactory {
      private def unused = throw new IllegalStateException("the factory must not be used")
      def createConnection() = unused
      def createConnection(user: String, password: String) = unused
      def createContext() = unused
      def createContext(user: String, password: String) = unused
      def createContext(user: String, password: String, sessionMode: Int) = unused
      def createContext(sessionMode: Int) = unused
    }

  test("the cumulative mode is refused because one acknowledge would settle earlier deliveries") {
    assert(JmsBroker.refusal(JmsSettings.default).isDefined)
    assert(JmsBroker.refusal(JmsSettings.default.withAcknowledgeMode(Session.CLIENT_ACKNOWLEDGE)).isDefined)
  }

  test("a provider's individual mode is accepted") {
    assertEquals(
      JmsBroker.refusal(JmsSettings.default.withAcknowledgeMode(org.apache.activemq.ActiveMQSession.INDIVIDUAL_ACKNOWLEDGE)),
      None,
    )
    assertEquals(
      JmsBroker.refusal(
        JmsSettings.default.withAcknowledgeMode(
          org.apache.activemq.artemis.api.jms.ActiveMQJMSConstants.INDIVIDUAL_ACKNOWLEDGE
        )
      ),
      None,
    )
  }

  test("the cumulative mode can be chosen on purpose") {
    assertEquals(JmsBroker.refusal(JmsSettings.default.withCumulativeAcknowledge(true)), None)
  }

  test("a broker is not opened with a mode that cannot be honoured") {
    JmsBroker
      .bytes[IO](untouched, JmsSettings.default, Entropy.system[IO])
      .use(_ => IO.unit)
      .attempt
      .map(result => assert(result.left.exists(_.isInstanceOf[MqError.Unsupported]), result.toString))
  }
}
