package kots.messaging.sqs

import munit.FunSuite

final class SqsRecoverableCodesSuite extends FunSuite {

  test("throttling and availability codes are recoverable") {
    List("ServiceUnavailable", "ThrottlingException", "RequestThrottled", "InternalError").foreach(code =>
      assert(SqsBroker.recoverableCodes(code), code)
    )
  }

  test("a sender's own fault is not recoverable") {
    List("InvalidParameterValue", "AccessDenied", "").foreach(code =>
      assert(!SqsBroker.recoverableCodes(code), code)
    )
  }
}
