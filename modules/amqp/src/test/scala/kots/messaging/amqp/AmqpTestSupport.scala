package kots.messaging.amqp

import cats.effect.IO
import cats.effect.kernel.Resource
import kots.messaging._

object AmqpTestSupport {

  val uri: String = sys.env.getOrElse("AMQP_URI", "amqp://guest:guest@127.0.0.1:5672")

  val nonce: String = java.lang.Long.toHexString(System.nanoTime())

  def broker(settings: AmqpSettings = AmqpSettings.local(uri)): Resource[IO, Broker[IO, String]] =
    AmqpBroker.bytes[IO](settings, Entropy.system[IO]).map(Transcode.broker(_, Codec.utf8))

  def queue(name: String): Destination = Names.destination(s"$name-$nonce")

  /** Declares a direct exchange that goes away with its last binding, and binds a queue to it. */
  def bind(exchange: String, routingKey: String, queue: String): IO[Unit] =
    IO.blocking {
      val factory = new com.rabbitmq.client.ConnectionFactory()
      factory.setUri(uri)
      val connection = factory.newConnection()
      try {
        val channel = connection.createChannel()
        try {
          channel.exchangeDeclare(exchange, "direct", false, true, null)
          channel.queueBind(queue, exchange, routingKey)
          ()
        } finally channel.close()
      } finally connection.close()
    }

  /** Binds a queue to a headers exchange that routes only messages carrying every given header. */
  def bindHeaders(exchange: String, queue: String, headers: Map[String, String]): IO[Unit] =
    IO.blocking {
      val factory = new com.rabbitmq.client.ConnectionFactory()
      factory.setUri(uri)
      val connection = factory.newConnection()
      try {
        val channel = connection.createChannel()
        try {
          channel.exchangeDeclare(exchange, "headers", false, true, null)
          val arguments = new java.util.HashMap[String, AnyRef]()
          arguments.put("x-match", "all")
          headers.foreach { case (name, value) => arguments.put(name, value) }
          channel.queueBind(queue, exchange, "", arguments)
          ()
        } finally channel.close()
      } finally connection.close()
    }

  val container: String = sys.env.getOrElse("AMQP_CONTAINER", "kots-messaging-rabbitmq-1")

  /** Restarts the broker and returns once it accepts connections again. */
  def restartBroker: IO[Unit] =
    IO.blocking {
      val code = sys.process.Process(Seq("docker", "restart", container)).!
      require(code == 0, s"the broker did not restart ($code)")
    } *> accepting

  private def accepting: IO[Unit] =
    IO.blocking {
      val factory = new com.rabbitmq.client.ConnectionFactory()
      factory.setUri(uri)
      factory.newConnection().close()
    }.handleErrorWith(_ => IO.sleep(scala.concurrent.duration.DurationInt(500).millis) *> accepting)

  /** A queue whose rejections dead-letter to a TTL queue that dead-letters back, as an operator would set it
    * up.
    */
  def retryLoop(main: String, retry: String, ttlMillis: Int): IO[Unit] =
    IO.blocking {
      val factory = new com.rabbitmq.client.ConnectionFactory()
      factory.setUri(uri)
      val connection = factory.newConnection()
      try {
        val channel = connection.createChannel()
        try {
          val back = new java.util.HashMap[String, AnyRef]()
          back.put("x-dead-letter-exchange", "")
          back.put("x-dead-letter-routing-key", main)
          back.put("x-message-ttl", Integer.valueOf(ttlMillis))
          channel.queueDeclare(retry, true, false, false, back)
          val forward = new java.util.HashMap[String, AnyRef]()
          forward.put("x-dead-letter-exchange", "")
          forward.put("x-dead-letter-routing-key", retry)
          channel.queueDeclare(main, true, false, false, forward)
          ()
        } finally channel.close()
      } finally connection.close()
    }

  val settingsWithoutBackoff: ConsumerSettings =
    ConsumerSettings.default.withBackoff(Backoff.none)
}
