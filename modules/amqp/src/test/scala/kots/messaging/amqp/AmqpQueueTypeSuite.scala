package kots.messaging.amqp

import cats.effect.IO

final class AmqpQueueTypeSuite extends AmqpSuite {

  private def typeOf(name: String): IO[String] =
    IO.blocking {
      val request = java.net.http.HttpRequest
        .newBuilder(java.net.URI.create(s"http://127.0.0.1:15672/api/queues/%2F/$name"))
        .header(
          "Authorization",
          "Basic " + java.util.Base64.getEncoder.encodeToString("guest:guest".getBytes),
        )
        .build()
      val body = java.net.http.HttpClient
        .newHttpClient()
        .send(request, java.net.http.HttpResponse.BodyHandlers.ofString())
        .body()
      "\"type\":\"([a-z]+)\"".r.findFirstMatchIn(body).map(_.group(1)).getOrElse(body)
    }

  test("a queue declared with the quorum type is a quorum queue") {
    val declared = queue("typed-quorum")
    AmqpTestSupport
      .broker(AmqpSettings.local(AmqpTestSupport.uri).withQueueType("quorum"))
      .use(_.admin.declare(declared))
      .flatMap(_ => typeOf(declared.name))
      .map(kind => assertEquals(kind, "quorum"))
  }

  test("a queue declared with no type keeps the broker's own default") {
    val declared = queue("typed-default")
    AmqpTestSupport
      .broker()
      .use(_.admin.declare(declared))
      .flatMap(_ => typeOf(declared.name))
      .map(kind => assertEquals(kind, "classic"))
  }
}
