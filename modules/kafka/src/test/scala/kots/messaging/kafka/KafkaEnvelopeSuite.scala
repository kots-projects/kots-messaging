package kots.messaging.kafka

import munit.FunSuite
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.header.internals.RecordHeader

import java.nio.charset.StandardCharsets.UTF_8

final class KafkaEnvelopeSuite extends FunSuite {

  private def record(headers: (String, Array[Byte])*): ConsumerRecord[Array[Byte], Array[Byte]] = {
    val consumed = new ConsumerRecord[Array[Byte], Array[Byte]]("topic", 0, 7L, null, "body".getBytes(UTF_8))
    headers.foreach { case (key, value) => consumed.headers().add(new RecordHeader(key, value)) }
    consumed
  }

  test("a record with a null header value is received and the header reads as absent") {
    val envelope = KafkaBroker.envelopeOf(
      record("task" -> "add".getBytes(UTF_8), "eta" -> null, "group" -> null)
    )
    assertEquals(envelope.message.headers.get("task"), Some("add"))
    assertEquals(envelope.message.headers.contains("eta"), false)
    assertEquals(envelope.message.headers.contains("group"), false)
  }

  test("a record without headers starts at its first attempt") {
    assertEquals(KafkaBroker.envelopeOf(record()).attempt, 1)
  }
}
