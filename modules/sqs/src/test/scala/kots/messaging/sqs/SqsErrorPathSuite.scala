package kots.messaging.sqs

import cats.effect.IO
import kots.messaging._
import munit.CatsEffectSuite

final class SqsErrorPathSuite extends CatsEffectSuite {

  test("publishing to a deleted queue that is not recreated is a refusal") {
    val gone = SqsTestSupport.queue("deleted")
    val strict = SqsTestSupport.settings.withCreateIfMissing(false)
    SqsBroker
      .bytes[IO](SqsTestSupport.settings, Entropy.system[IO])
      .use(creator => creator.admin.declare(gone) *> creator.admin.delete(gone))
      .flatMap(_ =>
        SqsBroker
          .bytes[IO](strict, Entropy.system[IO])
          .use(_.producer(gone).use(_.send(Message.of(Array[Byte](1)))))
          .attempt
          .map(result => assert(result.left.exists(_.isInstanceOf[MqError.Refused]), result.toString))
      )
  }
}
