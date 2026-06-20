package kots.messaging

import cats.Eq
import cats.effect.IO
import cats.effect.testkit.TestControl
import cats.laws.discipline.{ContravariantTests, FunctorTests, InvariantTests}
import cats.syntax.all._
import munit.{CatsEffectSuite, DisciplineSuite}
import org.scalacheck.{Arbitrary, Gen}

import java.nio.charset.StandardCharsets.UTF_8

/** The laws of each side of a codec, and a typed end built from one side. */
final class CodecSidesSuite extends CatsEffectSuite with DisciplineSuite {

  private val inputs: List[Array[Byte]] = List("", "0", "7", "-3", "abc").map(_.getBytes(UTF_8))

  private implicit val eqError: Eq[CodecError] = Eq.by(_.description)

  private implicit def arbitraryEncoder[A](implicit show: Arbitrary[A => String]): Arbitrary[Encoder[A]] =
    Arbitrary(
      show.arbitrary.map(f => new Encoder[A] { def encode(value: A): Array[Byte] = f(value).getBytes(UTF_8) }),
    )

  private implicit def arbitraryDecoder[A: Arbitrary]: Arbitrary[Decoder[A]] =
    Arbitrary(Arbitrary.arbitrary[String => Option[A]].map { f =>
      new Decoder[A] {
        def decode(bytes: Array[Byte]): Either[CodecError, A] =
          f(new String(bytes, UTF_8)).toRight(CodecError("refused"))
      }
    })

  private implicit def arbitraryCodec[A: Arbitrary](implicit
    show: Arbitrary[A => String],
  ): Arbitrary[Codec[A]] =
    Arbitrary(for { e <- arbitraryEncoder[A].arbitrary; d <- arbitraryDecoder[A].arbitrary } yield {
      new Codec[A] {
        def encode(value: A): Array[Byte] = e.encode(value)
        def decode(bytes: Array[Byte]): Either[CodecError, A] = d.decode(bytes)
      }
    })

  private def samples[A: Arbitrary]: List[A] = Gen.listOfN(5, Arbitrary.arbitrary[A]).sample.getOrElse(Nil)

  private implicit def eqEncoder[A: Arbitrary]: Eq[Encoder[A]] = {
    val values = samples[A]
    Eq.instance((l, r) => values.map(l.encode(_).toList) == values.map(r.encode(_).toList))
  }

  private implicit def eqDecoder[A: Eq]: Eq[Decoder[A]] =
    Eq.instance((l, r) => inputs.map(l.decode) === inputs.map(r.decode))

  private implicit def eqCodec[A: Arbitrary: Eq]: Eq[Codec[A]] =
    Eq.instance((l, r) => eqEncoder[A].eqv(l, r) && eqDecoder[A].eqv(l, r))

  checkAll("Encoder", ContravariantTests[Encoder].contravariant[Int, Int, Int])
  checkAll("Decoder", FunctorTests[Decoder].functor[Int, Int, Int])
  checkAll("Codec", InvariantTests[Codec].invariant[Int, Int, Int])

  private val destination = Names.destination("sided")

  test("a producer runs from an encoder and a consumer from a decoder") {
    val lengths: Encoder[Int] = (Codec.utf8: Encoder[String]).contramap[Int](n => "x" * n)
    val sizes: Decoder[Int] = (Codec.utf8: Decoder[String]).map(_.length)
    TestControl
      .executeEmbed(StubBroker.create[IO, Array[Byte]](Capabilities.none).flatMap { broker =>
        (broker.producer(destination), broker.consumer(destination, ConsumerSettings.default)).tupled.use {
          case (producer, consumer) =>
            Transcode.producer(producer, lengths).send(Message.of(3)) *>
              Transcode
                .consumer(consumer, sizes, ConsumerSettings.default)
                .receive
                .map(_.map(_.envelope.message.payload))
        }
      })
      .assertEquals(Some(3))
  }
}
