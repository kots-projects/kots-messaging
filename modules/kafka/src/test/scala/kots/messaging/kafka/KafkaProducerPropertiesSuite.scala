package kots.messaging.kafka

import munit.FunSuite

final class KafkaProducerPropertiesSuite extends FunSuite {

  private val properties =
    KafkaBroker.producerProperties(KafkaSettings.local("localhost:9092", "group"))

  test("the producer is idempotent so a retried publish keeps its place") {
    assertEquals(properties.get("enable.idempotence"), "true")
  }

  test("every replica acknowledges before a publish completes") {
    assertEquals(properties.get("acks"), "all")
  }
}
