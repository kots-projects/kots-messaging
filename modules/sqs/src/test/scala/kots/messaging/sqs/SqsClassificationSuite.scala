package kots.messaging.sqs

import kots.messaging._
import munit.FunSuite
import software.amazon.awssdk.awscore.exception.AwsErrorDetails
import software.amazon.awssdk.core.exception.SdkClientException
import software.amazon.awssdk.services.sqs.model.{QueueDoesNotExistException, SqsException}

final class SqsClassificationSuite extends FunSuite {

  private def kind(error: Throwable): Throwable = SqsBroker.told(error)

  private def service(code: String, status: Int): SqsException =
    SqsException
      .builder()
      .statusCode(status)
      .awsErrorDetails(AwsErrorDetails.builder().errorCode(code).build())
      .message(code)
      .build()
      .asInstanceOf[SqsException]

  test("a throttle is a hiccup") {
    assert(kind(service("ThrottlingException", 400)).isInstanceOf[MqError.Transient])
  }

  test("a server fault is a hiccup") {
    assert(kind(service("Whatever", 503)).isInstanceOf[MqError.Transient])
  }

  test("a sender's fault is a refusal") {
    assert(kind(service("AccessDenied", 403)).isInstanceOf[MqError.Refused])
  }

  test("a missing queue is a refusal") {
    assert(kind(QueueDoesNotExistException.builder().message("none").build()).isInstanceOf[MqError.Refused])
  }

  test("a network failure is a hiccup") {
    assert(kind(SdkClientException.create("no route")).isInstanceOf[MqError.Transient])
  }

  test("what the core raises is told as well") {
    assert(kind(CodecError("bad")).isInstanceOf[MqError.Poison])
  }
}
