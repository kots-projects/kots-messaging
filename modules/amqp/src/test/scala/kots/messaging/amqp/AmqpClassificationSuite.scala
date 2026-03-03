package kots.messaging.amqp

import kots.messaging._
import munit.FunSuite

final class AmqpClassificationSuite extends FunSuite {

  private def kind(error: Throwable): Throwable = AmqpBroker.told(error)

  test("a refused or returned publish is a refusal") {
    assert(kind(AmqpPublishFailed.Unroutable("q", "NO_ROUTE")).isInstanceOf[MqError.Refused])
    assert(kind(AmqpPublishFailed.Refused("nacked")).isInstanceOf[MqError.Refused])
  }

  test("a closed channel is closed") {
    assert(kind(AmqpChannelClosed("q")).isInstanceOf[MqError.Closed])
  }

  test("a lost connection is a hiccup") {
    assert(kind(new java.net.ConnectException("down")).isInstanceOf[MqError.Transient])
    assert(kind(new java.util.concurrent.TimeoutException("slow")).isInstanceOf[MqError.Transient])
  }

  test("what the core raises is told as well") {
    assert(kind(CodecError("bad")).isInstanceOf[MqError.Poison])
    assert(kind(CapabilityUnsupported(Capability.Delay)).isInstanceOf[MqError.Unsupported])
  }

  test("a failure no rule knows is left as it is") {
    val other = new RuntimeException("boom")
    assertEquals(kind(other), other)
  }

  test("a failure already told keeps its kind") {
    val told = MqError.Poison("x")
    assertEquals(kind(told), told)
  }
}
