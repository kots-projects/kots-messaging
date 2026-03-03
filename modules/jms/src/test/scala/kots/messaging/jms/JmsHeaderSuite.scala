package kots.messaging.jms

import munit.FunSuite

final class JmsHeaderSuite extends FunSuite {

  test("a header name round-trips through its property name") {
    List("task", "x-trace", "with space", "ключ", "").foreach { header =>
      assertEquals(JmsBroker.headerOf(JmsBroker.propertyOf(header)), Some(header))
    }
  }

  test("a property name is a plain identifier whatever the header was") {
    val property = JmsBroker.propertyOf("a b-ключ")
    assert(property.matches("[A-Za-z0-9_]+"), property)
  }

  test("a property that is not a header reads as none") {
    assertEquals(JmsBroker.headerOf("JMSXGroupID"), None)
    assertEquals(JmsBroker.headerOf(JmsBroker.attemptProperty), None)
  }

  test("a malformed header property reads as none") {
    assertEquals(JmsBroker.headerOf(JmsBroker.headerPrefix + "abc"), None)
  }
}
