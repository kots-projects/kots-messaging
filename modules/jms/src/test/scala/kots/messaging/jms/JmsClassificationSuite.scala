package kots.messaging.jms

import jakarta.jms.{JMSException, JMSSecurityException}
import kots.messaging._
import munit.FunSuite

final class JmsClassificationSuite extends FunSuite {

  private def kind(error: Throwable): Throwable = JmsBroker.told(error)

  test("a closed consumer is closed") {
    assert(kind(JmsConsumerClosed("q")).isInstanceOf[MqError.Closed])
  }

  test("a refused login is a refusal") {
    assert(kind(new JMSSecurityException("no")).isInstanceOf[MqError.Refused])
  }

  test("a provider failure is a hiccup") {
    assert(kind(new JMSException("lost")).isInstanceOf[MqError.Transient])
  }

  test("what the core raises is told as well") {
    assert(kind(CapabilityUnsupported(Capability.Delay)).isInstanceOf[MqError.Unsupported])
  }
}
