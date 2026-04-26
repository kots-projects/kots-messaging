package kots.messaging

/** A header value as a broker types it, where the wire format has types. */
sealed trait Header {

  /** The printed form, the one `Message.headers` carries. */
  def printed: String
}

object Header {
  final case class Text(value: String) extends Header { def printed: String = value }
  final case class Whole(value: Long) extends Header { def printed: String = value.toString }
  final case class Real(value: Double) extends Header { def printed: String = value.toString }
  final case class Flag(value: Boolean) extends Header { def printed: String = value.toString }

  /** No value where the wire format allows one, such as a null in a list. */
  case object Absent extends Header { def printed: String = "null" }

  final case class Items(values: List[Header]) extends Header {
    def printed: String = values.map(_.printed).mkString("[", ",", "]")
  }
}
