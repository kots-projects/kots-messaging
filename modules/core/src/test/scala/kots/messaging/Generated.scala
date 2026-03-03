package kots.messaging

import org.scalacheck.Gen
import org.scalacheck.rng.Seed

/** Payloads with awkward characters, generated and fixed by a seed. */
object Generated {

  private val codePoint: Gen[Int] =
    Gen.choose(0, 0x10ffff).suchThat(point => point < 0xd800 || point > 0xdfff)

  val text: Gen[String] =
    Gen
      .listOf(Gen.frequency(4 -> Gen.choose(0x20, 0x7e), 2 -> Gen.choose(0, 0x1f), 3 -> codePoint))
      .map(points => points.map(point => new String(Character.toChars(point))).mkString)

  val awkward: List[String] =
    List("\u0000", "\n", "\t", "\u0001\u001f", "a b", "😀", "ключ", "ÿĀ")

  def bodies(count: Int): List[String] =
    awkward ::: Gen.listOfN(count, text).pureApply(Gen.Parameters.default, Seed(20261203L))
}
