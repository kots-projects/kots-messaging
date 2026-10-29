package kots.messaging.jms

import cats.effect.kernel.{Async, Resource}
import cats.effect.std.{Dispatcher, Mutex, Queue}
import cats.syntax.all._
import jakarta.jms.{
  ExceptionListener,
  JMSException,
  BytesMessage,
  Connection,
  DeliveryMode,
  ConnectionFactory,
  Message => JmsMessage,
  MessageListener,
  MessageProducer,
  Session,
  TextMessage,
}
import kots.messaging._

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration._

/** Jakarta Messaging adapter; one session per producer and per consumer. */
object JmsBroker {

  private[jms] val classification: PartialFunction[Throwable, MqError] = {
    case error: JmsConsumerClosed => MqError.Closed(error.getMessage, Some(error))
    case error: JmsConnectionFailed => MqError.Closed(error.getMessage, Some(error))
    case error: jakarta.jms.JMSSecurityException => MqError.Refused(error.getMessage, Some(error))
    case error: jakarta.jms.IllegalStateException => MqError.Closed(error.getMessage, Some(error))
    case error: jakarta.jms.JMSException => MqError.Transient(error.getMessage, Some(error))
  }

  private[jms] val told: Throwable => Throwable =
    Classified.classify(classification.orElse(Classified.core))

  /** The bytes of a bytes or text body, or the kind of body it is instead. */
  private[jms] def payloadOf(message: JmsMessage): Either[String, Array[Byte]] =
    message match {
      case bytes: BytesMessage =>
        val body = new Array[Byte](bytes.getBodyLength.toInt)
        bytes.readBytes(body)
        Right(body)
      case text: TextMessage => Right(Option(text.getText).getOrElse("").getBytes(UTF_8))
      case other             => Left(other.getClass.getSimpleName)
    }

  private[jms] val attemptProperty = "x_mq_attempt"
  private[jms] val keyProperty = "x_mq_key"
  private[jms] val headerPrefix = "x_mq_h_"
  private[jms] val contentTypeProperty = "x_mq_content_type"
  private[jms] val contentEncodingProperty = "x_mq_content_encoding"

  /** Property name for a header, so any header name is a valid identifier. */
  private[jms] def propertyOf(header: String): String =
    headerPrefix + header.getBytes(UTF_8).map(byte => f"${byte & 0xff}%02x").mkString

  private[jms] def headerOf(property: String): Option[String] =
    if (!property.startsWith(headerPrefix)) None
    else {
      val hex = property.drop(headerPrefix.length)
      if (hex.length % 2 != 0) None
      else
        Some(
          new String(
            hex.grouped(2).map(pair => Integer.parseInt(pair, 16).toByte).toArray,
            UTF_8,
          )
        )
    }

  /** Why a mode cannot settle one delivery at a time, when it cannot. */
  private[jms] def refusal(settings: JmsSettings): Option[MqError.Unsupported] =
    Option.when(settings.acknowledgeMode == Session.CLIENT_ACKNOWLEDGE && !settings.cumulativeAcknowledge)(
      MqError.Unsupported(
        "CLIENT_ACKNOWLEDGE settles every earlier delivery; choose a provider individual mode or allow it"
      )
    )

  def bytes[F[_]](
    factory: ConnectionFactory,
    settings: JmsSettings,
    entropy: Entropy[F],
  )(implicit F: Async[F]): Resource[F, Broker[F, Array[Byte]]] =
    refusal(settings).fold(connect(factory, settings, entropy))(error =>
      Resource.raiseError[F, Broker[F, Array[Byte]], Throwable](error)
    )

  private def connect[F[_]](
    factory: ConnectionFactory,
    settings: JmsSettings,
    entropy: Entropy[F],
  )(implicit F: Async[F]): Resource[F, Broker[F, Array[Byte]]] =
    Resource
      .eval(F.delay(new AtomicReference[Option[Throwable]](None)))
      .flatMap(failure =>
        Resource
          .make(F.blocking {
            val connection = factory.createConnection()
            connection.setExceptionListener(new ExceptionListener {
              def onException(error: JMSException): Unit = failure.set(Some(error))
            })
            connection.start()
            connection
          })(connection => F.blocking(connection.close()))
          .map(client =>
            Classified.broker[F, Array[Byte]](new JmsBroker[F](client, settings, entropy, failure))(told)
          )
      )
}

private final class JmsBroker[F[_]](
  connection: Connection,
  settings: JmsSettings,
  entropy: Entropy[F],
  failure: AtomicReference[Option[Throwable]],
)(implicit F: Async[F])
  extends Broker[F, Array[Byte]] {

  import JmsBroker._

  val capabilities: Capabilities = {
    val base = Capabilities.of(Capability.Batch, Capability.DeadLetter, Capability.Expiry)
    val withDelay = if (settings.delaySupported) base.and(Capability.Delay) else base
    if (settings.prioritySupported) withDelay.and(Capability.Priority) else withDelay
  }

  val events: BrokerEvents[F] = BrokerEvents.quiet[F]

  val admin: Admin[F] = Admin.unsupported[F]

  private def sessionResource(mode: Int): Resource[F, Session] =
    Resource.make(F.blocking(connection.createSession(false, mode)))(session =>
      F.blocking(session.close())
    )

  def producer(destination: Destination): Resource[F, Producer[F, Array[Byte]]] =
    for {
      session <- sessionResource(Session.AUTO_ACKNOWLEDGE)
      sender <- Resource.make(
        F.blocking(session.createProducer(session.createQueue(destination.name)))
      )(client => F.blocking(client.close()))
      guard <- Resource.eval(Mutex[F])
    } yield new Producer[F, Array[Byte]] {

      def send(message: Message[Array[Byte]]): F[MessageId] =
        publish(session, sender, guard, message, 1, None)

      def sendAfter(message: Message[Array[Byte]], delay: FiniteDuration): F[MessageId] =
        if (settings.delaySupported) publish(session, sender, guard, message, 1, Some(delay))
        else F.raiseError(CapabilityUnsupported(Capability.Delay))

      def sendBatch(
        messages: List[Message[Array[Byte]]]
      ): F[List[Either[SendFailure, MessageId]]] =
        messages.traverse(message => send(message).attempt.map(_.leftMap(SendFailure.of)))
    }

  def consumer(
    destination: Destination,
    consumerSettings: ConsumerSettings,
  ): Resource[F, Consumer[F, Array[Byte]]] =
    openConsumer(destination, consumerSettings).map(SettleOnce.consumer(_))

  private def openConsumer(
    destination: Destination,
    consumerSettings: ConsumerSettings,
  ): Resource[F, Consumer[F, Array[Byte]]] =
    for {
      session <- sessionResource(settings.acknowledgeMode)
      reader <- Resource.make(
        F.blocking(session.createConsumer(session.createQueue(destination.name)))
      )(client => F.blocking(client.close()))
      retrySession <- sessionResource(Session.AUTO_ACKNOWLEDGE)
      guard <- Resource.eval(Mutex[F])
      retryGuard <- Resource.eval(Mutex[F])
      inflight <- Resource.eval(F.ref(Set.empty[String]))
      poisoned <- Resource.eval(F.ref(Option.empty[String]))
      receiving <- Resource.eval(Mutex[F])
      arrivals <- Resource.eval(Queue.bounded[F, JmsMessage](consumerSettings.prefetch max 1))
      dispatcher <- Dispatcher.sequential[F](await = false)
      open <- Resource.make(F.ref(true))(_.set(false))
      _ <- Resource.eval(
        F.blocking(
          reader.setMessageListener(new MessageListener {
            def onMessage(message: JmsMessage): Unit =
              dispatcher.unsafeRunAndForget(arrivals.offer(message))
          })
        )
      )
    } yield new Consumer[F, Array[Byte]] {

      def receive: F[Option[Delivery[F, Array[Byte]]]] = receiveBatch(1).map(_.headOption)

      def receiveBatch(max: Int): F[List[Delivery[F, Array[Byte]]]] =
        receiving.lock.surround(
          for {
          earlier <- poisoned.getAndSet(None)
          _ <- earlier.traverse_(kind => F.raiseError[Unit](MqError.Poison(kind)))
          held <- inflight.get
          room = math.max(0, math.min(max, consumerSettings.prefetch - held.size))
          messages <- poll(room, Nil)
          kept <- messages.traverseFilter(message =>
            payloadOf(message).fold(
              kind => park(message, kind).as(Option.empty[(JmsMessage, Array[Byte])]),
              body => F.pure(Option((message, body))),
            ),
          )
          _ <- inflight.update(_ ++ kept.map(_._1.getJMSMessageID))
          now <- if (kept.isEmpty) poisoned.getAndSet(None) else F.pure(Option.empty[String])
          _ <- now.traverse_(kind => F.raiseError[Unit](MqError.Poison(kind)))
        } yield kept.map { case (message, body) => delivered(message, body, destination, consumerSettings) }
        )

      def ackAll(deliveries: List[Delivery[F, Array[Byte]]]): F[Unit] =
        deliveries.traverse_(_.ack)

      def rejectAll(deliveries: List[Delivery[F, Array[Byte]]]): F[Unit] =
        deliveries.traverse_(_.reject)

      def releaseAll(deliveries: List[Delivery[F, Array[Byte]]]): F[Unit] =
        deliveries.traverse_(_.release)

      def extendAll(deliveries: List[Delivery[F, Array[Byte]]], by: FiniteDuration): F[Unit] =
        if (deliveries.isEmpty) F.unit
        else F.raiseError(CapabilityUnsupported(Capability.LeaseExtension))

      private def poll(room: Int, taken: List[JmsMessage]): F[List[JmsMessage]] =
        if (taken.size >= room) F.pure(taken)
        else if (taken.isEmpty)
          F.timeoutTo(
            arrivals.take.map(Option(_)),
            settings.receiveTimeout,
            F.pure(Option.empty[JmsMessage]),
          ).flatMap {
            case Some(message) => poll(room, taken :+ message)
            case None =>
              F.delay(failure.get).flatMap {
                case Some(error) => F.raiseError(JmsConnectionFailed(destination.name, error))
                case None =>
                  open.get.ifM(F.pure(taken), F.raiseError(JmsConsumerClosed(destination.name)))
              }
          }
        else
          arrivals.tryTake.flatMap {
            case Some(message) => poll(room, taken :+ message)
            case None => F.pure(taken)
          }

      /** Parks an unreadable message, or keeps it and says so. */
      private def park(message: JmsMessage, kind: String): F[Unit] =
        consumerSettings.deadLetter match {
          case Some(parked) =>
            retryGuard.lock.surround(F.blocking {
              val sender = retrySession.createProducer(retrySession.createQueue(parked.name))
              try sender.send(message)
              finally sender.close()
            }) *> F.blocking(message.acknowledge())
          case None =>
            poisoned.set(Some(s"a $kind body cannot be read on ${destination.name}"))
        }

      private def delivered(
        message: JmsMessage,
        payload: Array[Byte],
        destination: Destination,
        consumerSettings: ConsumerSettings,
      ): Delivery[F, Array[Byte]] =
        new Delivery[F, Array[Byte]] {

          val envelope: Envelope[Array[Byte]] = envelopeOf(message, payload)

          val ack: F[Unit] =
            F.blocking(message.acknowledge()) *> inflight.update(_ - message.getJMSMessageID)

          val reject: F[Unit] =
            for {
              sample <- entropy.nextDouble
              _ <-
                if (envelope.attempt >= consumerSettings.maxAttempts)
                  consumerSettings.deadLetter.traverse_(parked =>
                    republish(parked, envelope.message, envelope.attempt, None)
                  )
                else
                  republish(
                    destination,
                    envelope.message,
                    envelope.attempt + 1,
                    Some(consumerSettings.backoff.delay(envelope.attempt, sample)),
                  )
              _ <- ack
            } yield ()

          val release: F[Unit] =
            republish(destination, envelope.message, envelope.attempt, None) *> ack

          val deadLetter: F[Unit] =
            consumerSettings.deadLetter.traverse_(parked =>
              republish(parked, envelope.message, envelope.attempt, None)
            ) *> ack

          val lost: Option[F[Unit]] =

            Some((F.sleep(100.millis) *> F.delay(failure.get.isDefined)).iterateUntil(identity).void)


          def extend(by: FiniteDuration): F[Unit] =
            F.raiseError(CapabilityUnsupported(Capability.LeaseExtension))
        }

      private def republish(
        destination: Destination,
        message: Message[Array[Byte]],
        attempt: Int,
        delay: Option[FiniteDuration],
      ): F[Unit] =
        Resource
          .make(
            F.blocking(retrySession.createProducer(retrySession.createQueue(destination.name)))
          )(sender => F.blocking(sender.close()))
          .use(sender => publish(retrySession, sender, retryGuard, message, attempt, delay).void)
    }

  private def envelopeOf(message: JmsMessage, payload: Array[Byte]): Envelope[Array[Byte]] = {
    val names = message.getPropertyNames
    val properties = Iterator
      .continually(if (names.hasMoreElements) Some(names.nextElement().toString) else None)
      .takeWhile(_.isDefined)
      .flatten
      .map(name => name -> message.getStringProperty(name))
      .filter { case (_, value) => value != null }
      .toMap
    val attempt = properties.get(attemptProperty).flatMap(_.toIntOption).getOrElse(1)
    val headers = properties.toList.flatMap { case (property, value) =>
      headerOf(property).map(_ -> value)
    }.toMap
    val carried = MessageProperties(
      contentType = properties.get(contentTypeProperty),
      contentEncoding = properties.get(contentEncodingProperty),
      correlationId = Option(message.getJMSCorrelationID),
      replyTo = Option(message.getJMSReplyTo).collect { case queue: jakarta.jms.Queue => queue.getQueueName }
        .flatMap(Destination.parse(_).toOption),
      priority = Some(message.getJMSPriority),
      persistent = message.getJMSDeliveryMode == DeliveryMode.PERSISTENT,
      expiry = Option(message.getJMSExpiration).filter(_ > 0L).map(at => (at - System.currentTimeMillis).max(1L).millis),
    )
    Envelope(
      MessageId(message.getJMSMessageID),
      Message(
        payload,
        headers,
        properties.get(keyProperty).map(MessageKey.apply),
        carried,
      ),
      attempt,
      message.getJMSRedelivered,
    )
  }

  private def publish(
    session: Session,
    sender: MessageProducer,
    guard: Mutex[F],
    message: Message[Array[Byte]],
    attempt: Int,
    delay: Option[FiniteDuration],
  ): F[MessageId] =
    guard.lock.surround(
      F.blocking {
        val body = session.createBytesMessage()
        body.writeBytes(message.payload)
        message.headers.foreach { case (name, value) =>
          body.setStringProperty(propertyOf(name), value)
        }
        message.key.foreach(key => body.setStringProperty(keyProperty, key.value))
        body.setStringProperty(attemptProperty, attempt.toString)
        val carried = message.properties
        carried.contentType.foreach(body.setStringProperty(contentTypeProperty, _))
        carried.contentEncoding.foreach(body.setStringProperty(contentEncodingProperty, _))
        carried.correlationId.foreach(body.setJMSCorrelationID)
        carried.replyTo.foreach(destination =>
          body.setJMSReplyTo(session.createQueue(destination.name))
        )
        sender.setPriority(carried.priority.getOrElse(JmsMessage.DEFAULT_PRIORITY))
        sender.setDeliveryMode(
          if (carried.persistent) DeliveryMode.PERSISTENT else DeliveryMode.NON_PERSISTENT
        )
        sender.setTimeToLive(carried.expiry.fold(0L)(_.toMillis.max(0L)))
        if (settings.delaySupported)
          sender.setDeliveryDelay(delay.fold(0L)(_.toMillis.max(0L)))
        sender.send(body)
        MessageId(body.getJMSMessageID)
      }
    )

}
