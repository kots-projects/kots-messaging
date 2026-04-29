package kots.messaging.amqp

import cats.effect.kernel.{Async, Deferred, Ref, Resource}
import cats.effect.std.{Dispatcher, Mutex, Queue}
import cats.syntax.all._
import com.rabbitmq.client.{
  AMQP,
  AlreadyClosedException,
  Channel,
  BlockedListener,
  ConfirmListener,
  Connection,
  ConnectionFactory,
  DefaultConsumer,
  ReturnListener,
  ShutdownSignalException,
}
import kots.messaging._

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

/** AMQP 0-9-1 adapter over the broker's own acknowledgement and routing. */
object AmqpBroker {

  private[amqp] val attemptHeader = "x-mq-attempt"
  private[amqp] val keyHeader = "x-mq-key"
  private[amqp] val deadLetterExchange = "x-dead-letter-exchange"
  private[amqp] val deadLetterRoutingKey = "x-dead-letter-routing-key"

  private[amqp] final case class Pushed(
    tag: Long,
    redelivered: Boolean,
    properties: AMQP.BasicProperties,
    body: Array[Byte],
    generation: Long,
  )

  def bytes[F[_]](settings: AmqpSettings, entropy: Entropy[F])(implicit
    F: Async[F],
  ): Resource[F, Broker[F, Array[Byte]]] =
    bytes(settings, entropy, (_: Throwable) => F.unit)

  /** The same, telling `failed` of a confirmation that could not be settled. */
  def bytes[F[_]](settings: AmqpSettings, entropy: Entropy[F], failed: Throwable => F[Unit])(implicit
    F: Async[F],
  ): Resource[F, Broker[F, Array[Byte]]] =
    for {
      blocked <- Resource.eval(F.delay(new AtomicReference[Option[String]](None)))
      recoveries <- Resource.eval(F.delay(new AtomicReference[RecoveryWindow](RecoveryWindow.empty)))
      connection <- Resource.make(connect[F](settings).adaptError { case error => told(error) })(open =>
        F.blocking(open.close()),
      )
      _ <- Resource.eval(
        F.delay(connection match {
          case recoverable: com.rabbitmq.client.Recoverable =>
            recoverable.addRecoveryListener(new com.rabbitmq.client.RecoveryListener {
              def handleRecovery(recovered: com.rabbitmq.client.Recoverable): Unit = {
                val at = scala.concurrent.duration.Duration.fromNanos(System.nanoTime())
                recoveries.updateAndGet(_.record(at))
                ()
              }
              def handleRecoveryStarted(started: com.rabbitmq.client.Recoverable): Unit = ()
            })
          case _ => ()
        }),
      )
      _ <- Resource.eval(
        F.blocking(
          connection.addBlockedListener(new BlockedListener {
            def handleBlocked(reason: String): Unit = blocked.set(Some(reason))
            def handleUnblocked(): Unit = blocked.set(None)
          }),
        ),
      )
    } yield Classified.broker[F, Array[Byte]](
      new AmqpBroker[F](connection, settings, entropy, blocked, recoveries, failed),
    )(told)

  /** A broker confirmation: its tag, whether it covers lower tags, the outcome. */
  private[amqp] final case class Confirmation(tag: Long, multiple: Boolean, outcome: Either[String, Unit])

  /** Settles confirmations in order; a failure goes to `failed`, never out. */
  private[amqp] def drained[F[_]](
    arrivals: Queue[F, Confirmation],
    settle: Confirmation => F[Unit],
    failed: Throwable => F[Unit],
  )(implicit F: Async[F]): F[Unit] =
    arrivals.take
      .flatMap(confirmation => settle(confirmation).handleErrorWith(e => failed(e).handleError(_ => ())))
      .foreverM[Unit]

  /** Tries each endpoint in order; the first that answers is the one used. */
  private def connect[F[_]](settings: AmqpSettings)(implicit F: Async[F]): F[Connection] = {
    def attempt(remaining: List[String], last: Option[Throwable]): F[Connection] =
      remaining match {
        case Nil =>
          F.raiseError(
            last.getOrElse(new IllegalArgumentException("no endpoint was given to connect to")),
          )
        case uri :: rest =>
          F.blocking {
            val factory = new ConnectionFactory()
            factory.setUri(uri)
            settings.connectionName.fold(factory.newConnection())(factory.newConnection)
          }.handleErrorWith(error => attempt(rest, Some(error)))
      }
    attempt(settings.uris, None)
  }

  /** The id the message carries, else one derived from its content so a redelivery keeps it. */
  /** The tag a single multiple ack may name: no other held delivery lies at or below it. */
  /** How often the broker dead-lettered the message for a rejection, from its own x-death record. */
  private[amqp] def deathCount(headers: Option[java.util.Map[String, AnyRef]]): Int =
    headers
      .flatMap(table => Option(table.get("x-death")))
      .collect { case entries: java.util.List[_] => entries.asScala.toList }
      .getOrElse(Nil)
      .collect { case entry: java.util.Map[_, _] => entry.asInstanceOf[java.util.Map[String, AnyRef]] }
      .filter(entry => Option(entry.get("reason")).exists(_.toString == "rejected"))
      .map(entry =>
        Option(entry.get("count")).collect { case count: java.lang.Number => count.intValue }.getOrElse(0),
      )
      .sum

  private[amqp] def toWire(header: Header): AnyRef =
    header match {
      case Header.Text(value)   => value
      case Header.Whole(value)  => java.lang.Long.valueOf(value)
      case Header.Real(value)   => java.lang.Double.valueOf(value)
      case Header.Flag(value)   => java.lang.Boolean.valueOf(value)
      case Header.Absent        => null
      case Header.Items(values) => new java.util.ArrayList[AnyRef](values.map(toWire).asJava)
    }

  private[amqp] def fromWire(value: Any): Header =
    value match {
      case null                    => Header.Absent
      case flag: java.lang.Boolean => Header.Flag(flag)
      case whole @ (_: java.lang.Integer | _: java.lang.Long | _: java.lang.Short | _: java.lang.Byte) =>
        Header.Whole(whole.asInstanceOf[java.lang.Number].longValue)
      case real @ (_: java.lang.Double | _: java.lang.Float) =>
        Header.Real(real.asInstanceOf[java.lang.Number].doubleValue)
      case items: java.util.List[_] => Header.Items(items.asScala.toList.map(fromWire))
      case other                    => Header.Text(other.toString)
    }

  private[amqp] def multipleAckPoint(batch: Set[Long], held: Set[Long]): Option[Long] =
    Option.when(batch.nonEmpty && held.filter(_ <= batch.max).subsetOf(batch))(batch.max)

  private[amqp] def identityOf(
    carried: Option[String],
    body: Array[Byte],
    headers: Map[String, String],
  ): String =
    carried.getOrElse {
      val digest = java.security.MessageDigest.getInstance("SHA-256")
      digest.update(body)
      headers.removed(attemptHeader).toList.sorted.foreach { case (name, value) =>
        digest.update(0.toByte)
        digest.update(name.getBytes(java.nio.charset.StandardCharsets.UTF_8))
        digest.update(0.toByte)
        digest.update(value.getBytes(java.nio.charset.StandardCharsets.UTF_8))
      }
      "h" + digest.digest().map(byte => f"${byte & 0xff}%02x").mkString
    }

  private[amqp] val classification: PartialFunction[Throwable, MqError] = {
    case error: AmqpPublishFailed                          => MqError.Refused(error.getMessage, Some(error))
    case error: AmqpChannelClosed                          => MqError.Closed(error.getMessage, Some(error))
    case error: AmqpDeliveryStale                          => MqError.Closed(error.getMessage, Some(error))
    case error: com.rabbitmq.client.AlreadyClosedException => MqError.Closed(error.getMessage, Some(error))
    case error: ShutdownSignalException                    => MqError.Closed(error.getMessage, Some(error))
    case error: com.rabbitmq.client.AuthenticationFailureException =>
      MqError.Refused(error.getMessage, Some(error))
    case error: com.rabbitmq.client.PossibleAuthenticationFailureException =>
      MqError.Refused(error.getMessage, Some(error))
    case error: java.io.IOException                   => MqError.Transient(error.getMessage, Some(error))
    case error: java.util.concurrent.TimeoutException => MqError.Transient(error.getMessage, Some(error))
  }

  private[amqp] val told: Throwable => Throwable =
    Classified.classify(classification.orElse(Classified.core))

  private[amqp] def preconditionFailed(error: Throwable): Boolean =
    error match {
      case signal: ShutdownSignalException =>
        signal.getReason match {
          case close: AMQP.Channel.Close => close.getReplyCode == 406
          case _                         => false
        }
      case other => Option(other.getCause).exists(preconditionFailed)
    }

  private[amqp] def queueArguments(deadLetter: Option[Destination]): Map[String, AnyRef] =
    deadLetter.fold(Map.empty[String, AnyRef])(parked =>
      Map(deadLetterExchange -> "", deadLetterRoutingKey -> parked.name),
    )
}

private final class AmqpBroker[F[_]](
  connection: Connection,
  settings: AmqpSettings,
  entropy: Entropy[F],
  blockedState: AtomicReference[Option[String]],
  recoveries: AtomicReference[RecoveryWindow],
  failed: Throwable => F[Unit],
)(implicit F: Async[F])
    extends Broker[F, Array[Byte]] {

  import AmqpBroker._

  val capabilities: Capabilities =
    Capabilities.of(
      Capability.Batch,
      Capability.Delay,
      Capability.DeadLetter,
      Capability.Topology,
      Capability.Expiry,
      Capability.Timestamp,
      Capability.TypedHeaders,
    )

  val events: BrokerEvents[F] = new BrokerEvents[F] {
    val blocked: F[Option[String]] = F.delay(blockedState.get)
    val recovering: F[Option[String]] = F.delay(
      recoveries.get
        .report(scala.concurrent.duration.Duration.fromNanos(System.nanoTime()), settings.recoveryWindow),
    )
  }

  private def typed(arguments: Map[String, AnyRef]): Map[String, AnyRef] =
    settings.queueType.fold(arguments)(kind => arguments + ("x-queue-type" -> (kind: AnyRef)))

  val admin: Admin[F] = new Admin[F] {

    def depth(destination: Destination): F[Option[Long]] =
      channelResource
        .use(channel =>
          F.blocking(Option(channel.queueDeclarePassive(destination.name).getMessageCount.toLong)),
        )
        .recover { case _: Throwable => None }

    def declare(destination: Destination): F[Unit] =
      channelResource.use(channel =>
        F.blocking(
          channel.queueDeclare(destination.name, true, false, false, typed(Map.empty[String, AnyRef]).asJava),
        ).void,
      )

    def purge(destination: Destination): F[Option[Long]] =
      channelResource.use(channel =>
        F.blocking(Option(channel.queuePurge(destination.name).getMessageCount.toLong)),
      )

    def delete(destination: Destination): F[Unit] =
      channelResource.use(channel => F.blocking(channel.queueDelete(destination.name)).void)
  }

  private def channelResource: Resource[F, Channel] =
    Resource.make(F.blocking(connection.createChannel()))(channel =>
      F.blocking(if (channel.isOpen) channel.close()).recover { case _: AlreadyClosedException => () },
    )

  private final class Confirming(
    val channel: Channel,
    val guard: Mutex[F],
    val returned: java.util.concurrent.ConcurrentHashMap[String, AmqpPublishFailed],
    val pending: Ref[F, Map[Long, Deferred[F, Either[String, Unit]]]],
  ) {

    def settle(tag: Long, multiple: Boolean, outcome: Either[String, Unit]): F[Unit] =
      pending
        .modify { current =>
          val (settled, rest) = current.partition { case (sequence, _) =>
            if (multiple) sequence <= tag else sequence == tag
          }
          (rest, settled.values.toList)
        }
        .flatMap(_.traverse_(_.complete(outcome).void))
  }

  /** A channel whose publishes are confirmed by the broker as they land. */
  private def confirming(channel: Channel): Resource[F, Confirming] =
    for {
      _ <- Resource.eval(F.blocking(channel.confirmSelect()))
      dispatcher <- Dispatcher.sequential[F](await = false)
      confirmations <- Resource.eval(Queue.unbounded[F, AmqpBroker.Confirmation])
      guard <- Resource.eval(Mutex[F])
      returned <- Resource.eval(
        F.delay(new java.util.concurrent.ConcurrentHashMap[String, AmqpPublishFailed]()),
      )
      pending <- Resource.eval(F.ref(Map.empty[Long, Deferred[F, Either[String, Unit]]]))
      publisher = new Confirming(channel, guard, returned, pending)
      _ <- F.background(
        AmqpBroker.drained[F](confirmations, c => publisher.settle(c.tag, c.multiple, c.outcome), failed),
      )
      _ <- Resource.eval(
        F.blocking {
          channel.addConfirmListener(new ConfirmListener {
            def handleAck(tag: Long, multiple: Boolean): Unit =
              settled(AmqpBroker.Confirmation(tag, multiple, Right(())))

            def handleNack(tag: Long, multiple: Boolean): Unit =
              settled(AmqpBroker.Confirmation(tag, multiple, Left("the broker refused the publish")))

            /** A confirmation arriving as this channel closes has no publish left to wait on, rather than
              * raised out of a callback the client answers by closing the channel.
              */
            private def settled(confirmation: AmqpBroker.Confirmation): Unit =
              try dispatcher.unsafeRunAndForget(confirmations.offer(confirmation))
              catch {
                case _: IllegalStateException => ()
              }
          })
          channel.addReturnListener(new ReturnListener {
            def handleReturn(
              replyCode: Int,
              replyText: String,
              exchange: String,
              routingKey: String,
              properties: AMQP.BasicProperties,
              body: Array[Byte],
            ): Unit =
              Option(properties.getMessageId).foreach(id =>
                returned.put(id, AmqpPublishFailed.returned(replyCode, replyText, routingKey)),
              )
          })
        },
      )
    } yield publisher

  def producer(destination: Destination): Resource[F, Producer[F, Array[Byte]]] =
    for {
      channel <- channelResource
      publisher <- confirming(channel)
      declared <- Resource.eval(F.ref(Set.empty[String]))
    } yield new Producer[F, Array[Byte]] {

      def send(message: Message[Array[Byte]]): F[MessageId] =
        publish(publisher, destination.exchange.getOrElse(""), destination.name, message, 1, None)

      def sendBatch(
        messages: List[Message[Array[Byte]]],
      ): F[List[Either[SendFailure, MessageId]]] =
        messages.traverse(message => send(message).attempt.map(_.leftMap(SendFailure.of)))

      def sendAfter(message: Message[Array[Byte]], delay: FiniteDuration): F[MessageId] = {
        val holding = s"${destination.name}.delay"
        for {
          known <- declared.get
          _ <- F
            .blocking(
              channel.queueDeclare(
                holding,
                true,
                false,
                false,
                Map[String, AnyRef](
                  deadLetterExchange -> "",
                  deadLetterRoutingKey -> destination.name,
                ).asJava,
              ),
            )
            .void
            .unlessA(known.contains(holding))
          _ <- declared.update(_ + holding)
          id <- publish(publisher, "", holding, message, 1, Some(delay.toMillis.max(0L).toString))
        } yield id
      }
    }

  def consumer(
    destination: Destination,
    consumerSettings: ConsumerSettings,
  ): Resource[F, Consumer[F, Array[Byte]]] =
    openConsumer(destination, consumerSettings).map(SettleOnce.consumer(_))

  /** Declares the queue as the consumer wants it; false when it already exists otherwise. */
  private def declareConsumed(destination: Destination, consumerSettings: ConsumerSettings): F[Boolean] =
    channelResource
      .use(probe =>
        F.blocking(
          probe.queueDeclare(
            destination.name,
            true,
            false,
            false,
            typed(queueArguments(consumerSettings.deadLetter)).asJava,
          ),
        ).as(true),
      )
      .recover { case error if preconditionFailed(error) => false }

  private def openConsumer(
    destination: Destination,
    consumerSettings: ConsumerSettings,
  ): Resource[F, Consumer[F, Array[Byte]]] =
    for {
      channel <- channelResource
      publisher <- confirming(channel)
      _ <- Resource.eval(F.blocking(channel.basicQos(consumerSettings.prefetch)))
      _ <- Resource.eval(
        consumerSettings.deadLetter.traverse_(parked =>
          F.blocking(
            channel.queueDeclare(
              parked.name,
              true,
              false,
              false,
              typed(Map.empty[String, AnyRef]).asJava,
            ),
          ).void,
        ),
      )
      routed <- Resource.eval(declareConsumed(destination, consumerSettings))
      generation <- Resource.eval(F.delay(new java.util.concurrent.atomic.AtomicLong(0L)))
      _ <- Resource.eval(
        F.delay(
          channel.addShutdownListener(new com.rabbitmq.client.ShutdownListener {
            def shutdownCompleted(cause: ShutdownSignalException): Unit = {
              generation.incrementAndGet()
              ()
            }
          }),
        ),
      )
      inflight <- Resource.eval(F.ref(Set.empty[Long]))
      lastGeneration <- Resource.eval(F.delay(generation.get).flatMap(F.ref))
      receiving <- Resource.eval(Mutex[F])
      arrivals <- Resource.eval(Queue.bounded[F, Pushed](consumerSettings.prefetch max 1))
      cancelled <- Resource.eval(F.delay(new java.util.concurrent.atomic.AtomicBoolean(false)))
      dispatcher <- Dispatcher.sequential[F](await = false)
      _ <- Resource.make(
        F.blocking(
          channel.basicConsume(
            destination.name,
            false,
            new DefaultConsumer(channel) {

              /** The broker ended the subscription, for instance by deleting the queue. */
              override def handleCancel(consumerTag: String): Unit = cancelled.set(true)

              /** A delivery arriving as this consumer closes is left unsettled for the broker to send again,
                * rather than raised out of a callback the client answers by closing the channel.
                */
              override def handleDelivery(
                consumerTag: String,
                envelope: com.rabbitmq.client.Envelope,
                properties: AMQP.BasicProperties,
                body: Array[Byte],
              ): Unit =
                try
                  dispatcher.unsafeRunAndForget(
                    arrivals.offer(
                      Pushed(
                        envelope.getDeliveryTag,
                        envelope.isRedeliver,
                        properties,
                        body,
                        generation.get,
                      ),
                    ),
                  )
                catch {
                  case _: IllegalStateException => ()
                }
            },
          ),
        ),
      )(tag => F.blocking(channel.basicCancel(tag)).attempt.void)
    } yield new Consumer[F, Array[Byte]] {

      private val guard: Mutex[F] = publisher.guard

      def receive: F[Option[Delivery[F, Array[Byte]]]] = receiveBatch(1).map(_.headOption)

      def receiveBatch(max: Int): F[List[Delivery[F, Array[Byte]]]] =
        receiving.lock.surround(
          for {
            now <- F.delay(generation.get)
            last <- lastGeneration.getAndSet(now)
            _ <- inflight.set(Set.empty).whenA(last != now)
            held <- inflight.get
            room = math.max(0, math.min(max, consumerSettings.prefetch - held.size))
            taken <- fetch(room, Nil)
            _ <- inflight.update(_ ++ taken.map(_.tag))
          } yield taken.map(pushed => new Valid(new Held(pushed)): Delivery[F, Array[Byte]]),
        )

      def ackAll(deliveries: List[Delivery[F, Array[Byte]]]): F[Unit] = {
        val (mine, others) = deliveries.partitionMap {
          case delivery: Valid @unchecked => Left(delivery)
          case other                      => Right(other)
        }
        F.delay(generation.get).flatMap { now =>
          if (mine.exists(_.born != now)) F.raiseError[Unit](AmqpDeliveryStale(destination.name))
          else acknowledgeTogether(mine.map(_.tag))
        } *> others.traverse_(_.ack)
      }

      private def acknowledgeTogether(tags: List[Long]): F[Unit] =
        if (tags.isEmpty) F.unit
        else
          guard.lock.surround(
            inflight.get.flatMap { held =>
              multipleAckPoint(tags.toSet, held) match {
                case Some(highest) =>
                  F.blocking(channel.basicAck(highest, true)) *> inflight.update(_ -- tags)
                case None =>
                  tags.traverse_(tag => F.blocking(channel.basicAck(tag, false)) *> inflight.update(_ - tag))
              }
            },
          )

      def rejectAll(deliveries: List[Delivery[F, Array[Byte]]]): F[Unit] =
        deliveries.traverse_(_.reject)

      def releaseAll(deliveries: List[Delivery[F, Array[Byte]]]): F[Unit] =
        deliveries.traverse_(_.release)

      def extendAll(deliveries: List[Delivery[F, Array[Byte]]], by: FiniteDuration): F[Unit] =
        if (deliveries.isEmpty) F.unit
        else F.raiseError(CapabilityUnsupported(Capability.LeaseExtension))

      private def fetch(room: Int, taken: List[Pushed]): F[List[Pushed]] =
        if (taken.size >= room) F.pure(taken)
        else if (taken.isEmpty)
          F.timeoutTo(
            arrivals.take.map(Option(_)),
            settings.receiveTimeout,
            F.pure(Option.empty[Pushed]),
          ).flatMap {
            case Some(pushed) if pushed.generation != generation.get => fetch(room, taken)
            case Some(pushed)                                        => fetch(room, taken :+ pushed)
            case None                                                =>
              F.blocking(channel.isOpen && !cancelled.get)
                .ifM(F.pure(taken), F.raiseError(AmqpChannelClosed(destination.name)))
          }
        else
          arrivals.tryTake.flatMap {
            case Some(pushed) if pushed.generation != generation.get => fetch(room, taken)
            case Some(pushed)                                        => fetch(room, taken :+ pushed)
            case None                                                => F.pure(taken)
          }

      private val holding: String = s"${destination.name}.delay"

      private val holdingDeclared: F[Unit] =
        F.blocking(
          channel.queueDeclare(
            holding,
            true,
            false,
            false,
            typed(
              Map[String, AnyRef](
                deadLetterExchange -> "",
                deadLetterRoutingKey -> destination.name,
              ),
            ).asJava,
          ),
        ).void

      /** Makes the message due again after the delay without holding the caller. */
      private def holdFor(delay: FiniteDuration, message: Message[Array[Byte]], attempt: Int): F[Unit] =
        guard.lock.surround(holdingDeclared) *>
          publish(publisher, "", holding, message, attempt, Some(delay.toMillis.max(0L).toString)).void

      private final class Valid(held: Held) extends Delivery.Delegating[F, Array[Byte], Array[Byte]](held) {
        val envelope: Envelope[Array[Byte]] = held.envelope
        val tag: Long = held.tag
        val born: Long = held.born

        private def current[A](settle: F[A]): F[A] =
          F.delay(generation.get).flatMap { now =>
            if (now == born) settle else F.raiseError[A](AmqpDeliveryStale(destination.name))
          }

        override def ack: F[Unit] = current(held.ack)
        override def reject: F[Unit] = current(held.reject)
        override def release: F[Unit] = current(held.release)
        override def deadLetter: F[Unit] = current(held.deadLetter)
      }

      private final class Held(pushed: Pushed) extends Delivery[F, Array[Byte]] {

        val tag: Long = pushed.tag

        val born: Long = pushed.generation

        val envelope: Envelope[Array[Byte]] = envelopeOf(pushed)

        val ack: F[Unit] =
          guard.lock.surround(
            F.blocking(channel.basicAck(tag, false)) *> inflight.update(_ - tag),
          )

        private val park: F[Unit] =
          if (routed || consumerSettings.deadLetter.isEmpty)
            guard.lock.surround(
              F.blocking(channel.basicReject(tag, false)) *> inflight.update(_ - tag),
            )
          else
            consumerSettings.deadLetter.traverse_(parked =>
              publish(publisher, "", parked.name, envelope.message, envelope.attempt, None),
            ) *> guard.lock.surround(
              F.blocking(channel.basicAck(tag, false)) *> inflight.update(_ - tag),
            )

        val reject: F[Unit] =
          if (envelope.attempt >= consumerSettings.maxAttempts) park
          else if (settings.brokerRetry)
            guard.lock.surround(
              F.blocking(channel.basicReject(tag, false)) *> inflight.update(_ - tag),
            )
          else
            for {
              sample <- entropy.nextDouble
              delay = consumerSettings.backoff.delay(envelope.attempt, sample)
              _ <-
                if (delay <= Duration.Zero)
                  publish(publisher, "", destination.name, envelope.message, envelope.attempt + 1, None).void
                else holdFor(delay, envelope.message, envelope.attempt + 1)
              _ <- guard.lock.surround(
                F.blocking(channel.basicAck(tag, false)) *> inflight.update(_ - tag),
              )
            } yield ()

        val release: F[Unit] =
          guard.lock.surround(
            F.blocking(channel.basicNack(tag, false, true)) *> inflight.update(_ - tag),
          )

        val deadLetter: F[Unit] = park

        val lost: Option[F[Unit]] =
          Some((F.sleep(100.millis) *> F.delay(generation.get != born)).iterateUntil(identity).void)

        def extend(by: FiniteDuration): F[Unit] =
          F.raiseError(CapabilityUnsupported(Capability.LeaseExtension))
      }
    }

  /** Reads a pushed delivery. A header with no value is read as absent. */
  private def envelopeOf(pushed: Pushed): Envelope[Array[Byte]] = {
    val read: Map[String, Header] = Option(pushed.properties.getHeaders)
      .fold(Map.empty[String, Header])(
        _.asScala.view
          .collect { case (name, value) if value != null => name -> fromWire(value) }
          .toMap,
      )
    val headers = read.map { case (name, header) => name -> header.printed }
    val typedRead = read.filter { case (_, header) => !header.isInstanceOf[Header.Text] }
    val own = headers.get(attemptHeader).flatMap(_.toIntOption).getOrElse(1)
    val counted =
      if (settings.brokerRetry) deathCount(Option(pushed.properties.getHeaders)) else 0
    val attempt = own + counted
    val id = identityOf(Option(pushed.properties.getMessageId), pushed.body, headers)
    val carried = MessageProperties(
      contentType = Option(pushed.properties.getContentType),
      contentEncoding = Option(pushed.properties.getContentEncoding),
      correlationId = Option(pushed.properties.getCorrelationId),
      replyTo = Option(pushed.properties.getReplyTo).flatMap(Destination.parse(_).toOption),
      priority = Option(pushed.properties.getPriority).map(_.intValue),
      persistent = Option(pushed.properties.getDeliveryMode).forall(_.intValue == 2),
      expiry = Option(pushed.properties.getExpiration).flatMap(_.toLongOption).map(_.millis),
      timestamp = Option(pushed.properties.getTimestamp).map(_.toInstant),
    )
    Envelope(
      MessageId(id),
      Message(
        pushed.body,
        headers - attemptHeader - keyHeader,
        headers.get(keyHeader).map(MessageKey.apply),
        carried,
        typedRead - attemptHeader - keyHeader,
      ),
      attempt,
      pushed.redelivered,
    )
  }

  /** A return precedes the confirmation of its own publish; it is found by the publish id. */
  private def unroutable(
    returned: java.util.concurrent.ConcurrentHashMap[String, AmqpPublishFailed],
    id: String,
  ): F[Option[AmqpPublishFailed]] =
    if (!settings.mandatory) F.pure(None) else F.delay(Option(returned.remove(id)))

  private def publish(
    publisher: Confirming,
    exchange: String,
    routingKey: String,
    message: Message[Array[Byte]],
    attempt: Int,
    expiration: Option[String],
  ): F[MessageId] =
    F.delay(java.util.UUID.randomUUID().toString).flatMap { id =>
      val headers: Map[String, AnyRef] =
        (message.headers -- message.typed.keys).map { case (name, value) => name -> (value: AnyRef) } ++
          message.typed.map { case (name, header) => name -> toWire(header) } ++
          message.key.map(key => keyHeader -> (key.value: AnyRef)).toMap +
          (attemptHeader -> (attempt.toString: AnyRef))
      val carried = message.properties
      val builder = new AMQP.BasicProperties.Builder()
        .messageId(id)
        .headers(headers.asJava)
        .deliveryMode(if (carried.persistent) 2 else 1)
      val typed = carried.contentType.fold(builder)(builder.contentType)
      val described = carried.contentEncoding.fold(typed)(typed.contentEncoding)
      val correlated = carried.correlationId.fold(described)(described.correlationId)
      val replied = carried.replyTo.fold(correlated)(destination => correlated.replyTo(destination.name))
      val prioritised =
        carried.priority.fold(replied)(value => replied.priority(Integer.valueOf(value)))
      val dated =
        carried.timestamp.fold(prioritised)(at => prioritised.timestamp(java.util.Date.from(at)))
      val lifetime = expiration.orElse(carried.expiry.map(_.toMillis.max(0L).toString))
      val properties = lifetime.fold(dated)(dated.expiration).build()

      val send: F[Deferred[F, Either[String, Unit]]] =
        F.deferred[Either[String, Unit]].flatTap { confirmation =>
          for {
            sequence <- F.blocking(publisher.channel.getNextPublishSeqNo)
            _ <- publisher.pending.update(_ + (sequence -> confirmation))
            _ <- F.blocking(
              publisher.channel
                .basicPublish(exchange, routingKey, settings.mandatory, properties, message.payload),
            )
          } yield ()
        }

      val awaited: F[MessageId] =
        for {
          refusal <- F.delay(blockedState.get)
          _ <- refusal.traverse_(reason =>
            F.raiseError[Unit](
              AmqpPublishFailed.Refused(s"the broker is blocking publishes: $reason"),
            ),
          )
          confirmation <- publisher.guard.lock.surround(send)
          outcome <- F.timeoutTo(
            confirmation.get,
            settings.confirmTimeout,
            F.pure(Left("the broker did not confirm the publish"): Either[String, Unit]),
          )
          _ <- outcome.fold(
            reason => F.raiseError[Unit](AmqpPublishFailed.NotConfirmed(reason)),
            _ => F.unit,
          )
          failure <- unroutable(publisher.returned, id)
          _ <- failure.traverse_(F.raiseError[Unit](_))
        } yield MessageId(id)

      F.timeoutTo(
        awaited,
        settings.confirmTimeout * 2,
        F.raiseError[MessageId](
          AmqpPublishFailed.NotConfirmed("the broker did not take the publish in time"),
        ),
      )
    }
}
