package kots.messaging.sqs

import munit.FunSuite

final class SqsAttributeRequestSuite extends FunSuite {

  private val base = SqsSettings.local("http://localhost:9324")

  test("by default only the attributes the adapter itself reads are requested") {
    assertEquals(SqsBroker.requestedAttributes(base).toSet, SqsBroker.reserved)
  }

  test("a header a caller reads is requested by name") {
    val requested = SqsBroker.requestedAttributes(base.withHeaderNames(Set("trace", "tenant")))
    assertEquals(requested.toSet, SqsBroker.reserved ++ Set("trace", "tenant"))
  }

  test("the request never says All") {
    assert(!SqsBroker.requestedAttributes(base.withHeaderNames(Set("a"))).contains("All"))
  }

  test("a name appears once even when a header repeats a reserved one") {
    val requested = SqsBroker.requestedAttributes(base.withHeaderNames(Set(SqsBroker.keyAttribute)))
    assertEquals(requested.size, requested.distinct.size)
  }
}
