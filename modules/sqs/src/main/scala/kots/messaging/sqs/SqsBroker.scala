package kots.messaging.sqs

import cats.effect.kernel.{Async, Resource}
import cats.effect.std.Mutex
import cats.syntax.all._
import kots.messaging._
import software.amazon.awssdk.auth.credentials.{AwsBasicCredentials, StaticCredentialsProvider}
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.sqs.SqsClient
import software.amazon.awssdk.services.sqs.model.{
  ChangeMessageVisibilityBatchRequest,
  ChangeMessageVisibilityBatchRequestEntry,
  ChangeMessageVisibilityRequest,
  CreateQueueRequest,
  DeleteMessageBatchRequest,
  DeleteMessageBatchRequestEntry,
  DeleteMessageRequest,
  DeleteQueueRequest,
  GetQueueAttributesRequest,
  GetQueueUrlRequest,
  Message => SqsMessage,
  MessageAttributeValue,
  MessageSystemAttributeName,
  QueueAttributeName,
  PurgeQueueRequest,
  QueueDoesNotExistException,
  ReceiveMessageRequest,
  SendMessageBatchRequest,
  SendMessageBatchRequestEntry,
  SendMessageRequest,
  SetQueueAttributesRequest,
}

import java.net.URI
import java.nio.ByteBuffer
import java.nio.charset.CodingErrorAction
import java.util.Base64
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Try

/** SQS adapter: the lease is a visibility timeout, the budget a redrive. */
object SqsBroker {

  private[sqs] def wholeSeconds(duration: FiniteDuration): Int =
    math.min(Int.MaxValue.toLong, math.max(0L, (duration.toMillis + 999L) / 1000L)).toInt

  private[sqs] val keyAttribute = "x-mq-key"
  private[sqs] val contentTypeAttribute = "x-mq-content-type"
  private[sqs] val contentEncodingAttribute = "x-mq-content-encoding"
  private[sqs] val correlationAttribute = "x-mq-correlation-id"
  private[sqs] val replyToAttribute = "x-mq-reply-to"
  private[sqs] val priorityAttribute = "x-mq-priority"
  private[sqs] val encodingAttribute = "x-mq-encoding"

  private[sqs] val reserved: Set[String] =
    Set(
      keyAttribute,
      contentTypeAttribute,
      contentEncodingAttribute,
      correlationAttribute,
      replyToAttribute,
      priorityAttribute,
      encodingAttribute,
    )

  private[sqs] final case class Body(text: String, base64: Boolean)

  private def accepted(point: Int): Boolean =
    point == 0x9 || point == 0xa || point == 0xd || (point >= 0x20 && point <= 0xd7ff) ||
      (point >= 0xe000 && point <= 0xfffd) || (point >= 0x10000 && point <= 0x10ffff)

  /** Text where the bytes are readable text the service accepts, else base64. */
  private[sqs] def encodeBody(bytes: Array[Byte]): Body =
    Try(
      java.nio.charset.StandardCharsets.UTF_8.newDecoder
        .onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT)
        .decode(ByteBuffer.wrap(bytes))
        .toString
    ).toOption.filter(_.codePoints().allMatch(point => accepted(point))) match {
      case Some(text) => Body(text, base64 = false)
      case None       => Body(Base64.getEncoder.encodeToString(bytes), base64 = true)
    }

  private[sqs] def decodeBody(text: String, base64: Boolean): Array[Byte] =
    if (base64) Try(Base64.getDecoder.decode(text)).getOrElse(text.getBytes(java.nio.charset.StandardCharsets.UTF_8))
    else text.getBytes(java.nio.charset.StandardCharsets.UTF_8)

  private[sqs] val classification: PartialFunction[Throwable, MqError] = {
    case error: software.amazon.awssdk.services.sqs.model.QueueDoesNotExistException =>
      MqError.Refused(error.getMessage, Some(error))
    case error: software.amazon.awssdk.services.sqs.model.SqsException
        if Option(error.awsErrorDetails).exists(details => recoverableCodes(details.errorCode)) =>
      MqError.Transient(error.getMessage, Some(error))
    case error: software.amazon.awssdk.services.sqs.model.SqsException if error.statusCode >= 500 =>
      MqError.Transient(error.getMessage, Some(error))
    case error: software.amazon.awssdk.services.sqs.model.SqsException =>
      MqError.Refused(error.getMessage, Some(error))
    case error: software.amazon.awssdk.core.exception.SdkClientException =>
      MqError.Transient(error.getMessage, Some(error))
    case error: IllegalStateException => MqError.Closed(error.getMessage, Some(error))
  }

  private[sqs] val told: Throwable => Throwable =
    Classified.classify(classification.orElse(Classified.core))

  private[sqs] def requestedAttributes(settings: SqsSettings): List[String] =
    (reserved.toList ++ settings.headerNames.toList).distinct

  private[sqs] val recoverableCodes: Set[String] =
    Set("ServiceUnavailable", "ThrottlingException", "RequestThrottled", "InternalError")

  def bytes[F[_]](settings: SqsSettings, entropy: Entropy[F])(implicit
    F: Async[F]
  ): Resource[F, Broker[F, Array[Byte]]] =
    client(settings).map(fromClient(_, settings, entropy))

  /** Over a client the caller built and owns. */
  def fromClient[F[_]](client: SqsClient, settings: SqsSettings, entropy: Entropy[F])(implicit
    F: Async[F]
  ): Broker[F, Array[Byte]] =
    Classified.broker[F, Array[Byte]](new SqsBroker[F](client, settings, entropy))(told)

  private def client[F[_]](settings: SqsSettings)(implicit F: Async[F]): Resource[F, SqsClient] =
    Resource
      .make(F.blocking {
        val builder = SqsClient
          .builder()
          .region(Region.of(settings.region))
          .credentialsProvider(
            StaticCredentialsProvider.create(
              AwsBasicCredentials.create(settings.accessKey, settings.secretKey)
            )
          )
        settings.endpoint.fold(builder)(uri => builder.endpointOverride(URI.create(uri))).build()
      })(open => F.blocking(open.close()))
}

private final class SqsBroker[F[_]](
  client: SqsClient,
  settings: SqsSettings,
  entropy: Entropy[F],
)(implicit F: Async[F])
  extends Broker[F, Array[Byte]] {

  import SqsBroker._

  val capabilities: Capabilities =
    Capabilities.of(
      Capability.Batch,
      Capability.Delay,
      Capability.DeadLetter,
      Capability.LeaseExtension,
      Capability.Topology,
    )

  val events: BrokerEvents[F] = BrokerEvents.quiet[F]

  val admin: Admin[F] = new Admin[F] {
    def depth(destination: Destination): F[Option[Long]] =
      queueUrl(destination)
        .flatMap(url =>
          F.blocking(
            client
              .getQueueAttributes(
                GetQueueAttributesRequest
                  .builder()
                  .queueUrl(url)
                  .attributeNames(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES)
                  .build()
              )
              .attributes()
              .get(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES)
          )
        )
        .map(value => Option(value).flatMap(_.toLongOption))
        .recover { case _: Throwable => None }

    def declare(destination: Destination): F[Unit] =
      F.blocking(
        client.createQueue(CreateQueueRequest.builder().queueName(destination.name).build())
      ).void

    def purge(destination: Destination): F[Option[Long]] =
      queueUrl(destination)
        .flatMap(url =>
          F.blocking(client.purgeQueue(PurgeQueueRequest.builder().queueUrl(url).build()))
        )
        .as(Option.empty[Long])

    def delete(destination: Destination): F[Unit] =
      queueUrl(destination)
        .flatMap(url =>
          F.blocking(client.deleteQueue(DeleteQueueRequest.builder().queueUrl(url).build()))
        )
        .void
  }

  def producer(destination: Destination): Resource[F, Producer[F, Array[Byte]]] =
    Resource.eval(queueUrl(destination)).map { url =>
      new Producer[F, Array[Byte]] {

        def send(message: Message[Array[Byte]]): F[MessageId] = publish(url, message, None)

        def sendAfter(message: Message[Array[Byte]], delay: FiniteDuration): F[MessageId] =
          publish(url, message, Some(delay))

        def sendBatch(
          messages: List[Message[Array[Byte]]]
        ): F[List[Either[SendFailure, MessageId]]] =
          messages.grouped(10).toList.flatTraverse(publishBatch(url, _))
      }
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
      url <- Resource.eval(queueUrl(destination))
      _ <- Resource.eval(redrive(url, consumerSettings))
      inflight <- Resource.eval(F.ref(Map.empty[String, FiniteDuration]))
      receiving <- Resource.eval(Mutex[F])
    } yield new Consumer[F, Array[Byte]] {

      def receive: F[Option[Delivery[F, Array[Byte]]]] = receiveBatch(1).map(_.headOption)

      def receiveBatch(max: Int): F[List[Delivery[F, Array[Byte]]]] =
        receiving.lock.surround(
          for {
          now <- F.monotonic
          held <- inflight.updateAndGet(_.filter { case (_, until) => until > now })
          room = math.max(0, math.min(math.min(max, 10), consumerSettings.prefetch - held.size))
          messages <-
            if (room <= 0) F.pure(List.empty[SqsMessage])
            else
              F.blocking(
                client
                  .receiveMessage(
                    ReceiveMessageRequest
                      .builder()
                      .queueUrl(url)
                      .maxNumberOfMessages(room)
                      .waitTimeSeconds(wholeSeconds(settings.waitTime))
                      .visibilityTimeout(wholeSeconds(consumerSettings.lease))
                      .messageAttributeNames(requestedAttributes(settings).asJava)
                      .messageSystemAttributeNames(
                        MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT
                      )
                      .build()
                  )
                  .messages()
                  .asScala
                  .toList
              )
          received <- F.monotonic
          _ <- inflight.update(_ ++ messages.map(_.receiptHandle -> (received + wholeSeconds(consumerSettings.lease).seconds)))
        } yield messages.map(new QueuedDelivery(_))
        )

      def ackAll(deliveries: List[Delivery[F, Array[Byte]]]): F[Unit] = {
        val (handles, others) = deliveries.partitionMap {
          case delivery: QueuedDelivery @unchecked => Left(delivery.handle)
          case other                               => Right(other)
        }
        deleteBatch(handles) *> others.traverse_(_.ack)
      }

      def rejectAll(deliveries: List[Delivery[F, Array[Byte]]]): F[Unit] =
        deliveries.traverse_(_.reject)

      def releaseAll(deliveries: List[Delivery[F, Array[Byte]]]): F[Unit] =
        deliveries.traverse_(_.release)

      def extendAll(deliveries: List[Delivery[F, Array[Byte]]], by: FiniteDuration): F[Unit] = {
        val (handles, others) = deliveries.partitionMap {
          case delivery: QueuedDelivery @unchecked => Left(delivery.handle)
          case other                               => Right(other)
        }
        visibilityBatch(handles, wholeSeconds(by)) *> leased(handles, by) *> others.traverse_(_.extend(by))
      }

      private def leased(handles: List[String], by: FiniteDuration): F[Unit] =
        F.monotonic.flatMap(now =>
          inflight.update(held => handles.foldLeft(held)((acc, h) => if (acc.contains(h)) acc.updated(h, now + wholeSeconds(by).seconds) else acc))
        )

      private def deleteBatch(handles: List[String]): F[Unit] =
        handles.grouped(10).toList.traverse_ { batch =>
          F.blocking(
            client.deleteMessageBatch(
              DeleteMessageBatchRequest
                .builder()
                .queueUrl(url)
                .entries(
                  batch.zipWithIndex.map { case (handle, index) =>
                    DeleteMessageBatchRequestEntry
                      .builder()
                      .id(index.toString)
                      .receiptHandle(handle)
                      .build()
                  }.asJava
                )
                .build()
            )
          ) *> inflight.update(_ -- batch)
        }

      private def visibilityBatch(handles: List[String], seconds: Int): F[Unit] =
        handles.grouped(10).toList.traverse_ { batch =>
          F.blocking(
            client.changeMessageVisibilityBatch(
              ChangeMessageVisibilityBatchRequest
                .builder()
                .queueUrl(url)
                .entries(
                  batch.zipWithIndex.map { case (handle, index) =>
                    ChangeMessageVisibilityBatchRequestEntry
                      .builder()
                      .id(index.toString)
                      .receiptHandle(handle)
                      .visibilityTimeout(seconds)
                      .build()
                  }.asJava
                )
                .build()
            )
          ).void
        }

      private final class QueuedDelivery(message: SqsMessage) extends Delivery[F, Array[Byte]] {

        val handle: String = message.receiptHandle

        val envelope: Envelope[Array[Byte]] = envelopeOf(message)

        val ack: F[Unit] =
          F.blocking(
            client.deleteMessage(
              DeleteMessageRequest.builder().queueUrl(url).receiptHandle(handle).build()
            )
          ).void *> inflight.update(_ - handle)

        val reject: F[Unit] =
          if (envelope.attempt >= consumerSettings.maxAttempts && consumerSettings.deadLetter.isEmpty)
            ack
          else
            for {
              sample <- entropy.nextDouble
              seconds = wholeSeconds(consumerSettings.backoff.delay(envelope.attempt, sample))
              _ <- changeVisibility(url, handle, seconds)
              _ <- inflight.update(_ - handle)
            } yield ()

        val release: F[Unit] =
          changeVisibility(url, handle, 0) *> inflight.update(_ - handle)

        val deadLetter: F[Unit] =
          consumerSettings.deadLetter.traverse_(parked =>
            queueUrl(parked).flatMap(parkedUrl => publish(parkedUrl, envelope.message, None))
          ) *> ack

        val lost: Option[F[Unit]] = None


        def extend(by: FiniteDuration): F[Unit] =
          changeVisibility(url, handle, wholeSeconds(by)) *> leased(List(handle), by)
      }
    }
  private def changeVisibility(url: String, handle: String, seconds: Int): F[Unit] =
    F.blocking(
      client.changeMessageVisibility(
        ChangeMessageVisibilityRequest
          .builder()
          .queueUrl(url)
          .receiptHandle(handle)
          .visibilityTimeout(seconds)
          .build()
      )
    ).void

  private def queueUrl(destination: Destination): F[String] =
    F.blocking(
      client.getQueueUrl(GetQueueUrlRequest.builder().queueName(destination.name).build()).queueUrl()
    ).recoverWith {
      case _: QueueDoesNotExistException if settings.createIfMissing =>
        F.blocking(
          client
            .createQueue(CreateQueueRequest.builder().queueName(destination.name).build())
            .queueUrl()
        )
    }

  private def redrive(url: String, consumerSettings: ConsumerSettings): F[Unit] =
    consumerSettings.deadLetter.traverse_ { parked =>
      for {
        parkedUrl <- queueUrl(parked)
        arn <- F.blocking(
          client
            .getQueueAttributes(
              GetQueueAttributesRequest
                .builder()
                .queueUrl(parkedUrl)
                .attributeNames(QueueAttributeName.QUEUE_ARN)
                .build()
            )
            .attributes()
            .get(QueueAttributeName.QUEUE_ARN)
        )
        policy =
          s"""{"deadLetterTargetArn":"$arn","maxReceiveCount":"${consumerSettings.maxAttempts}"}"""
        _ <- F.blocking(
          client.setQueueAttributes(
            SetQueueAttributesRequest
              .builder()
              .queueUrl(url)
              .attributes(Map(QueueAttributeName.REDRIVE_POLICY -> policy).asJava)
              .build()
          )
        )
      } yield ()
    }

  private def envelopeOf(message: SqsMessage): Envelope[Array[Byte]] = {
    val attributes = message.messageAttributes.asScala
    val headers = attributes.view
      .collect {
        case (name, value) if !reserved.contains(name) => name -> value.stringValue
      }
      .toMap
    val carried = MessageProperties(
      contentType = attributes.get(contentTypeAttribute).map(_.stringValue),
      contentEncoding = attributes.get(contentEncodingAttribute).map(_.stringValue),
      correlationId = attributes.get(correlationAttribute).map(_.stringValue),
      replyTo = attributes.get(replyToAttribute).flatMap(value => Destination.parse(value.stringValue).toOption),
      priority = attributes.get(priorityAttribute).flatMap(_.stringValue.toIntOption),
      persistent = true,
      expiry = None,
    )
    val attempt = Option(
      message.attributes.get(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT)
    ).flatMap(_.toIntOption).getOrElse(1)
    Envelope(
      MessageId(message.messageId),
      Message(
        decodeBody(message.body, attributes.get(encodingAttribute).exists(_.stringValue == "base64")),
        headers,
        attributes.get(keyAttribute).map(value => MessageKey(value.stringValue)),
        carried,
      ),
      attempt,
      attempt > 1,
    )
  }

  private def attributesOf(message: Message[Array[Byte]]): Map[String, MessageAttributeValue] = {
    def attribute(value: String): MessageAttributeValue =
      MessageAttributeValue.builder().dataType("String").stringValue(value).build()

    val carried = message.properties
    val described = List(
      carried.contentType.map(contentTypeAttribute -> _),
      carried.contentEncoding.map(contentEncodingAttribute -> _),
      carried.correlationId.map(correlationAttribute -> _),
      carried.replyTo.map(destination => replyToAttribute -> destination.name),
      carried.priority.map(value => priorityAttribute -> value.toString),
      message.key.map(key => keyAttribute -> key.value),
      Option.when(encodeBody(message.payload).base64)(encodingAttribute -> "base64"),
    ).flatten.toMap

    (message.headers ++ described).map { case (name, value) => name -> attribute(value) }
  }

  private def bodyOf(message: Message[Array[Byte]]): String = encodeBody(message.payload).text

  private def publish(
    url: String,
    message: Message[Array[Byte]],
    delay: Option[FiniteDuration],
  ): F[MessageId] =
    F.blocking {
      val builder = SendMessageRequest
        .builder()
        .queueUrl(url)
        .messageBody(bodyOf(message))
        .messageAttributes(attributesOf(message).asJava)
      delay
        .fold(builder)(value => builder.delaySeconds(wholeSeconds(value)))
        .build()
    }.flatMap(request => F.blocking(client.sendMessage(request)))
      .map(response => MessageId(response.messageId))

  private def publishBatch(
    url: String,
    messages: List[Message[Array[Byte]]],
  ): F[List[Either[SendFailure, MessageId]]] =
    if (messages.isEmpty) F.pure(List.empty)
    else {
      val entries = messages.zipWithIndex.map { case (message, index) =>
        SendMessageBatchRequestEntry
          .builder()
          .id(index.toString)
          .messageBody(bodyOf(message))
          .messageAttributes(attributesOf(message).asJava)
          .build()
      }
      F.blocking(
        client.sendMessageBatch(
          SendMessageBatchRequest.builder().queueUrl(url).entries(entries.asJava).build()
        )
      ).map { response =>
        val succeeded = response
          .successful()
          .asScala
          .map(entry => entry.id -> MessageId(entry.messageId))
          .toMap
        val failed = response
          .failed()
          .asScala
          .map(entry =>
            entry.id -> SendFailure(
              entry.code,
              entry.message,
              recoverable = !entry.senderFault || recoverableCodes(entry.code),
            )
          )
          .toMap
        messages.indices.toList.map { index =>
          val id = index.toString
          succeeded
            .get(id)
            .map(Right(_))
            .orElse(failed.get(id).map(Left(_)))
            .getOrElse(
              Left(SendFailure("Unknown", "the service reported no outcome", recoverable = false))
            )
        }
      }
    }
}
