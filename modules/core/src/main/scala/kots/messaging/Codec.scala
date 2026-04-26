package kots.messaging

import cats.{Contravariant, Functor, Invariant}

import java.nio.ByteBuffer
import java.nio.charset.CodingErrorAction
import java.nio.charset.StandardCharsets.UTF_8
import scala.util.Try

/** Writes a typed payload as the bytes on the wire. */
trait Encoder[-A] {
  def encode(value: A): Array[Byte]
}

/** Reads a typed payload from the bytes on the wire; reading parses. */
trait Decoder[+A] {
  def decode(bytes: Array[Byte]): Either[CodecError, A]
}

/** Codec between a typed payload and the bytes on the wire; decode parses. */
trait Codec[A] extends Encoder[A] with Decoder[A]

object Encoder {

  implicit val contravariant: Contravariant[Encoder] =
    new Contravariant[Encoder] {
      def contramap[A, B](fa: Encoder[A])(f: B => A): Encoder[B] =
        new Encoder[B] {
          def encode(value: B): Array[Byte] = fa.encode(f(value))
        }
    }
}

object Decoder {

  implicit val functor: Functor[Decoder] =
    new Functor[Decoder] {
      def map[A, B](fa: Decoder[A])(f: A => B): Decoder[B] =
        new Decoder[B] {
          def decode(bytes: Array[Byte]): Either[CodecError, B] = fa.decode(bytes).map(f)
        }
    }
}

/** Decode failure; the description never carries payload contents. */
final case class CodecError(description: String) extends RuntimeException(description)

object Codec {

  implicit val invariant: Invariant[Codec] =
    new Invariant[Codec] {
      def imap[A, B](fa: Codec[A])(f: A => B)(g: B => A): Codec[B] =
        new Codec[B] {
          def encode(value: B): Array[Byte] = fa.encode(g(value))
          def decode(bytes: Array[Byte]): Either[CodecError, B] = fa.decode(bytes).map(f)
        }
    }

  val bytes: Codec[Array[Byte]] =
    new Codec[Array[Byte]] {
      def encode(value: Array[Byte]): Array[Byte] = value
      def decode(bytes: Array[Byte]): Either[CodecError, Array[Byte]] = Right(bytes)
    }

  val utf8: Codec[String] =
    new Codec[String] {
      def encode(value: String): Array[Byte] = value.getBytes(UTF_8)
      def decode(bytes: Array[Byte]): Either[CodecError, String] =
        Try(
          UTF_8.newDecoder
            .onMalformedInput(CodingErrorAction.REPORT)
            .onUnmappableCharacter(CodingErrorAction.REPORT)
            .decode(ByteBuffer.wrap(bytes))
            .toString,
        ).toEither.left.map(_ => CodecError("not valid utf-8"))
    }
}
