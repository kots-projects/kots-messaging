package kots.messaging.sqs

import kots.messaging.Generated
import munit.ScalaCheckSuite
import org.scalacheck.Prop.forAll

import java.nio.charset.StandardCharsets.UTF_8

final class SqsBodySuite extends ScalaCheckSuite {

  private def allowed(text: String): Boolean =
    text.codePoints().toArray.forall(point =>
      point == 0x9 || point == 0xa || point == 0xd || (point >= 0x20 && point <= 0xd7ff) ||
        (point >= 0xe000 && point <= 0xfffd) || (point >= 0x10000 && point <= 0x10ffff)
    )

  property("any bytes round-trip through the body") {
    forAll { (bytes: Array[Byte]) =>
      val body = SqsBroker.encodeBody(bytes)
      SqsBroker.decodeBody(body.text, body.base64).toList == bytes.toList
    }
  }

  property("any generated text round-trips and the body is one the service accepts") {
    forAll(Generated.text) { text =>
      val body = SqsBroker.encodeBody(text.getBytes(UTF_8))
      allowed(body.text) && SqsBroker.decodeBody(body.text, body.base64).toList == text.getBytes(UTF_8).toList
    }
  }

  test("readable text is sent as text so another client can read it") {
    val body = SqsBroker.encodeBody("ключ".getBytes(UTF_8))
    assertEquals((body.text, body.base64), ("ключ", false))
  }

  test("control characters make the body base64") {
    val body = SqsBroker.encodeBody(Array[Byte](0x01, 0x41))
    assert(body.base64)
    assert(allowed(body.text))
  }

  test("invalid utf-8 makes the body base64") {
    assert(SqsBroker.encodeBody(Array[Byte](0xc3.toByte, 0x28)).base64)
  }

  test("a body marked base64 that is not base64 reads as its own text") {
    assertEquals(new String(SqsBroker.decodeBody("not base64!", base64 = true), UTF_8), "not base64!")
  }
}
