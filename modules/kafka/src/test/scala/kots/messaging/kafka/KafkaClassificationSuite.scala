package kots.messaging.kafka

import kots.messaging._
import munit.FunSuite
import org.apache.kafka.common.errors.{AuthorizationException, SerializationException, TimeoutException}

final class KafkaClassificationSuite extends FunSuite {

  private def kind(error: Throwable): Throwable = KafkaBroker.told(error)

  test("a retriable failure is a hiccup") {
    assert(kind(new TimeoutException("slow")).isInstanceOf[MqError.Transient])
  }

  test("a refused credential is a refusal") {
    assert(kind(new org.apache.kafka.common.errors.TopicAuthorizationException("no")).isInstanceOf[MqError.Refused])
    assert(kind(new AuthorizationException("no")).isInstanceOf[MqError.Refused])
  }

  test("an unreadable record is poison") {
    assert(kind(new SerializationException("bad")).isInstanceOf[MqError.Poison])
  }

  test("a closed client is closed") {
    assert(kind(new IllegalStateException("closed")).isInstanceOf[MqError.Closed])
  }

  test("what the core raises is told as well") {
    assert(kind(CapabilityUnsupported(Capability.Delay)).isInstanceOf[MqError.Unsupported])
  }
}
