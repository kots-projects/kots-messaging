package kots.messaging.kafka

import munit.FunSuite
import org.apache.kafka.common.errors.{TimeoutException, TopicExistsException}

import java.util.concurrent.ExecutionException

final class KafkaTopologySuite extends FunSuite {

  test("a topic that already exists is the only declare failure that is absorbed") {
    val existing = new ExecutionException(new TopicExistsException("topic"))
    assert(KafkaBroker.topicExists(existing))
    assert(KafkaBroker.topicExists(new TopicExistsException("topic")))
  }

  test("a timeout or any other failure is reported") {
    assert(!KafkaBroker.topicExists(new ExecutionException(new TimeoutException("no broker"))))
    assert(!KafkaBroker.topicExists(new RuntimeException("boom")))
  }
}
