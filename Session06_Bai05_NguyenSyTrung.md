# BÀI 5: Thiết kế Hệ thống Hướng Sự kiện và Xử lý Đơn hàng

## Event-Driven Architecture cho OrderCompletedEvent

### 1. Ý đồ thiết kế quy trình ba bước

Quy trình được chia thành ba lượt để không biến việc chọn broker thành một quyết định theo thói quen:

1. **Options & Trade-offs:** so sánh Kafka và RabbitMQ theo kiểu tải, scale, độ bền, replay và vận hành.
2. **What-if outage:** kiểm tra điều gì xảy ra khi Email Service sập ba giờ; phân tích offset/ack, retention, DLQ và idempotency.
3. **Code Generation:** chuyển các quyết định đã kiểm chứng thành Kafka consumer có retry, DLT, Redis idempotency và logging.

Một điểm quan trọng: Kafka thường đảm bảo giao nhận **at-least-once**, không tự tạo exactly-once cho side effect là gửi email. Redis có thể lưu trạng thái `SENT` để bỏ qua event trùng, nhưng vẫn có khoảng mù nếu process sập sau khi mail server đã nhận email nhưng trước khi Redis được cập nhật. Vì vậy, email provider phải nhận cùng `Idempotency-Key` theo event ID hoặc hệ thống phải có email-delivery record bền vững/Outbox để đạt hiệu quả "gửi một lần" trong thực tế.

## 2. Prompt Bước 1 - Options & Trade-offs

```text
Bạn là Event-Driven Architect cho SpeedyCart. Hệ thống phát OrderCompletedEvent
sau khi đơn hoàn tất; ba consumer độc lập là Email Service, Loyalty Service và
Warehouse Service cần nhận event mà không làm chậm API đặt hàng.

Chưa viết code. Hãy so sánh Apache Kafka và RabbitMQ cho bài toán này.

Yêu cầu:
1. Lập bảng về mô hình message/event, throughput, latency, ordering, routing,
   consumer scale, replay/retention, acknowledgement, retry/DLQ, độ tin cậy,
   vận hành và chi phí.
2. Nêu cách mỗi broker xử lý khi Email Service dừng ba giờ.
3. Phân biệt work queue với event stream/pub-sub; giải thích consumer group
   của Kafka và queue/binding của RabbitMQ.
4. Không nói công nghệ nào luôn tốt nhất. Đưa khuyến nghị có điều kiện cho
   SpeedyCart và các giả định cần xác nhận: event volume, retention, replay,
   năng lực vận hành, thứ tự và SLA email.
5. Nêu yêu cầu Transactional Outbox để tránh database đã hoàn tất order nhưng
   event chưa được publish.

Trả lời tiếng Việt với bảng Markdown, kiến trúc ASCII và kết luận.
```

## 3. Prompt Bước 2 - What-if Email Service sập

```text
Tiếp tục vai trò Distributed Systems Architect, dựa trên lựa chọn broker ở
Bước 1.

What-if: Email Service sập nguồn trong 3 giờ sau khi OrderCompletedEvent đã
được publish. Hãy phân tích liệu message có mất không và thiết kế cơ chế để
khi service khởi động lại, mỗi đơn chỉ gửi một email xác nhận.

Yêu cầu:
1. Giải thích điều kiện để event không mất: broker durable/replication,
   topic/queue retention, consumer acknowledgement/offset chỉ commit sau xử
   lý thành công hoặc sau khi đã đưa sang DLT.
2. Phân tích retry ngắn hạn, DLT sau 3 lần và quy trình DLQ re-drive khi Mail
   Server hồi phục. Không được nói event trong DLT tự quay về consumer.
3. Thiết kế Redis Idempotency Key Store theo `email:sent:{eventId}` và lock
   processing TTL. Nêu TTL của key SENT phải dài hơn thời gian Kafka replay/
   retention dự kiến.
4. Chỉ ra race/crash gap: đánh dấu SENT trước gửi có thể mất email; đánh dấu
   sau gửi có thể gửi trùng nếu crash giữa hai bước.
5. Đề xuất cách đạt hiệu quả exactly-once: gửi cùng idempotency key tới email
   provider hoặc dùng bảng EmailDelivery/Outbox unique eventId, reconciliation
   sau crash. Không khẳng định Redis một mình bảo đảm exactly-once.
6. Nếu Redis lỗi, không gửi email mù; cho consumer retry/DLT và cảnh báo.
7. Nêu metric, alert và quy trình vận hành cho backlog, consumer lag, retry,
   DLT, Redis error và email success.

Đầu ra gồm sequence ASCII, state transition và khuyến nghị vận hành. Chưa
viết Java code.
```

## 4. Prompt Bước 3 - Code Generation with Structured Reasoning

```text
Bạn là Senior Java Developer. Dựa trên hai bước trước, hãy viết Java 17,
Spring Boot 3, Spring for Apache Kafka, Spring Data Redis và Lombok cho một
Kafka consumer OrderEventListener.

Trước code, trình bày ngắn các bước thiết kế và invariant có thể kiểm chứng;
không cần tiết lộ suy nghĩ nội bộ dài dòng.

Ràng buộc code:
1. Dùng @KafkaListener nhận OrderCompletedEvent từ topic `order.completed`.
2. Dùng StringRedisTemplate (RedisTemplate<String, String>) kiểm tra key
   `email:sent:{eventId}` trước khi gọi EmailService. Dùng lock
   `email:processing:{eventId}` với SET NX + TTL để giảm xử lý song song.
3. Nếu event đã SENT thì log và return để Kafka commit offset, không gửi lại.
4. Gọi EmailService với eventId làm idempotency key. Chỉ set SENT sau khi
   EmailService thành công; nếu set SENT lỗi sau khi provider nhận email,
   retry vẫn dùng cùng idempotency key.
5. Nếu lỗi mail server/network hoặc Redis, ném RuntimeException để
   DefaultErrorHandler retry 3 lần sau lần gọi đầu bằng backoff. Sau 3 retry,
   publish event sang `order.completed.DLT` bằng DeadLetterPublishingRecoverer.
6. Log @Slf4j ở INFO/WARN/ERROR dùng eventId/orderId, tuyệt đối không log email
   address, mail body, API token hoặc credential.
7. Event schema phải validate eventId/orderId. Event không hợp lệ đi thẳng DLT,
   không retry vô ích.
8. Tạo Kafka listener container factory/error handler và giải thích DLT
   retention + DLQ re-drive sau khi Mail Server hồi phục.
9. Nêu rõ giới hạn end-to-end exactly-once và test cần chạy trước Production.

Chia code đúng file, import đầy đủ, không pseudo-code.
```

## 5. Minh chứng thực tế: Toàn bộ log chat ba lượt

> Log dưới đây sao chép toàn bộ phản hồi văn bản của ba lượt tương tác liên tiếp với LLM tương đương.

````markdown
### LƯỢT 1 - SO SÁNH KAFKA VÀ RABBITMQ

**Người dùng:**

Bạn là Event-Driven Architect cho SpeedyCart. Hãy so sánh Apache Kafka và
RabbitMQ để phát `OrderCompletedEvent` tới Email, Loyalty và Warehouse mà
không làm chậm API. Cần bảng về hiệu năng, scale, reliability, replay,
acknowledgement, retry/DLQ, vận hành; giải thích Email Service sập 3 giờ và
Transactional Outbox. Chưa viết code.

**AI:**

| Tiêu chí | Apache Kafka | RabbitMQ |
|---|---|---|
| Mô hình chính | Distributed event log/stream phân vùng | Message broker thiên về queue và routing |
| Throughput | Rất cao, phù hợp event stream lớn | Cao cho work queue nhưng thường không chọn khi cần event replay lớn |
| Scale consumer | Consumer group, scale đến số partition; mỗi partition có thứ tự | Nhiều consumer cùng queue; scale theo consumer/queue và prefetch |
| Pub-sub | Mỗi consumer group có offset độc lập, Email/Loyalty/Warehouse đều đọc event riêng | Exchange + binding tạo queue riêng cho từng service |
| Retention/replay | Lưu event theo thời gian/kích thước; có thể replay từ offset | Message thường bị xóa sau ack; replay cần thiết kế queue/DLQ riêng |
| Ordering | Bảo đảm trong một partition, cần key theo orderId nếu cần thứ tự đơn | Có thứ tự trong queue trong điều kiện nhất định, nhưng concurrent consumer làm giảm tính toàn cục |
| Ack/recovery | Offset chỉ commit sau xử lý; consumer có thể đọc lại | Ack/Nack; message unacked có thể được requeue |
| Retry/DLQ | Retry topic/DLT hoặc error handler; cần chính sách vận hành | TTL/retry queue/DLX khá trực tiếp |
| Reliability | Replication, ISR, acks, retention; cần cấu hình cluster đúng | Durable exchange/queue/message, publisher confirm, quorum queue/replication |
| Vận hành | Phức tạp hơn: partition, retention, rebalance, lag, cluster | Routing thuận tiện nhưng vẫn cần cluster, queue depth, DLX và HA |
| Phù hợp | Event sourcing, audit/replay, nhiều consumer độc lập, stream lớn | Work queue, routing linh hoạt, tác vụ nền và retry per-message |

Nếu Email Service dừng ba giờ, Kafka vẫn giữ event nếu topic retention dài hơn thời gian outage và broker durable/replicated. Email consumer group không commit offset của event chưa xử lý thành công, nên khi service lên sẽ tiếp tục đọc. Nếu chính sách chỉ retry ba lần rồi gửi DLT, event không mất nhưng nằm tại DLT và cần một DLQ re-drive worker hoặc thao tác vận hành để publish lại sau khi Mail Server phục hồi.

RabbitMQ cũng có thể giữ message nếu queue/message durable và consumer chưa ack. Khi consumer lên lại, message unacked/requeued được phân phối tiếp. Sau khi đã ack thì RabbitMQ không là kho replay dài hạn như Kafka.

**Khuyến nghị có điều kiện:** chọn Kafka nếu SpeedyCart cần event log, replay, audit, nhiều consumer group độc lập và volume tăng cao. Chọn RabbitMQ nếu trọng tâm là work queue/routing, retention dài không cần thiết và đội ngũ quen vận hành RabbitMQ. Với `OrderCompletedEvent` được Email, Loyalty, Warehouse cùng consume độc lập và có giá trị audit/replay, Kafka là lựa chọn hợp lý nếu tổ chức đủ năng lực vận hành.

Để tránh database commit order nhưng broker không nhận event, Order Service ghi `OrderCompletedEvent` vào bảng Outbox trong cùng database transaction. Outbox publisher đọc bản ghi chưa publish và phát lên Kafka với key `orderId`; publisher phải idempotent và theo dõi trạng thái publish.

```text
Order Service Transaction
  |
  +--> Order DB
  +--> Outbox table
             |
             v
       Outbox Publisher --> Kafka topic: order.completed
                                  |
             +--------------------+-------------------+
             v                    v                   v
        Email group          Loyalty group       Warehouse group
```

---

### LƯỢT 2 - EMAIL SERVICE SẬP BA GIỜ VÀ IDEMPOTENCY

**Người dùng:**

What-if Email Service sập 3 giờ sau khi event được publish trên Kafka. Hãy
thiết kế để event không mất và mỗi order chỉ nhận một email. Dùng Redis
idempotency key store, phân tích crash gap, DLT sau 3 retry, DLQ re-drive,
Redis outage, metric và state transition. Chưa viết Java code.

**AI:**

Event không mất khi các điều kiện sau đúng: Kafka topic có replication/ISR phù hợp, producer dùng acks phù hợp, retention dài hơn ít nhất ba giờ cộng thời gian vận hành, consumer chỉ commit offset sau khi thành công hoặc khi recoverer đã ghi event bền vững sang DLT. Nếu Email Service dừng, consumer lag tăng. Sau ba lần retry ngắn hạn, `DefaultErrorHandler` có thể publish event sang `order.completed.DLT`; offset ở topic gốc được xử lý theo chính sách recoverer. Event không bị mất nhưng không tự động quay lại topic gốc. Khi Mail Server hồi phục, DLQ re-drive worker đọc DLT, kiểm tra nguyên nhân rồi publish lại event với cùng `eventId`.

Redis state:

```text
email:processing:{eventId} = PROCESSING, TTL 5 minutes
email:sent:{eventId}       = SENT,       TTL 30 days or longer than replay window
```

Sequence xử lý:

```text
Kafka record
  |
  v
Check sent key ---------- exists --> Skip email, commit offset
  |
  absent
  v
SET processing NX EX ---- locked by other worker --> Retry later
  |
  acquired
  v
Call Email Provider with Idempotency-Key = eventId
  |                         |
  | success                 | confirmed failure
  v                         v
Set sent key               Delete processing key, throw for Kafka retry
  |
  v
Delete processing key --> Commit offset
```

Không nên set `SENT` trước khi gửi: process có thể crash ngay sau set, khiến mọi retry bỏ qua và email bị mất. Nếu set `SENT` sau gửi, process có thể crash sau khi provider nhận mail nhưng trước khi Redis set, và retry có nguy cơ gửi trùng.

Vì thế Redis một mình không thể chứng minh exactly-once cho side effect ngoài hệ thống. Gửi cùng `Idempotency-Key=eventId` tới email provider là cách chính để provider deduplicate retry. Nếu provider không hỗ trợ, lưu `EmailDelivery(eventId UNIQUE, status)` trong database cùng transactional outbox rồi reconciliation là lựa chọn bền hơn. Redis vẫn hữu ích để giảm duplicate nhanh và khóa cạnh tranh.

Redis lỗi phải làm consumer throw và retry/DLT; không gửi email khi không thể quyết định event đã gửi hay chưa. Metric/alert: consumer lag, retry count, DLT depth/age, email accepted/failed, Redis latency/error, lock contention, sent-key hit, topic retention headroom và DLQ re-drive success. DLT cần retention đủ dài để không mất event trong lúc Mail Service outage.

---

### LƯỢT 3 - KAFKA CONSUMER, REDIS, RETRY VÀ DLT

**Người dùng:**

Bạn là Senior Java Developer. Hãy viết Java 17/Spring Boot 3 cho Kafka
consumer `OrderEventListener`: `@KafkaListener` topic `order.completed`, dùng
StringRedisTemplate kiểm tra `email:sent:{eventId}` và lock NX TTL, gọi
EmailService với event ID là idempotency key. Retry 3 lần cho mail/Redis lỗi,
DLT `order.completed.DLT` sau retry, event không hợp lệ đi thẳng DLT, @Slf4j,
không log email/token. Trước code trình bày bước thiết kế ngắn gọn, sau code
nêu DLQ re-drive, exactly-once limit và test Production.

**AI:**

Invariant:

1. Một event hợp lệ có `eventId` và `orderId`.
2. `SENT` nghĩa là Email Service đã được gọi thành công với idempotency key đó.
3. Không có `SENT` thì phải lấy lock Redis trước khi gửi; nếu Redis không hoạt động thì không gửi mù.
4. Mail/Redis lỗi được ném ra để Kafka error handler retry ba lần, sau đó đưa DLT.
5. Duplicate event gặp key `SENT` sẽ return bình thường, do đó offset được commit mà không gửi thêm email.

```java
// OrderCompletedEvent.java
package com.speedycart.notification;

import java.time.Instant;
import java.util.UUID;

public record OrderCompletedEvent(
        UUID eventId,
        String orderId,
        String customerEmail,
        Instant completedAt) {
}

// InvalidOrderEventException.java
package com.speedycart.notification;

public class InvalidOrderEventException extends RuntimeException {
    public InvalidOrderEventException(String message) {
        super(message);
    }
}

// EventProcessingInProgressException.java
package com.speedycart.notification;

public class EventProcessingInProgressException extends RuntimeException {
    public EventProcessingInProgressException(String eventId) {
        super("Email processing is already in progress for event " + eventId);
    }
}

// MailServerException.java
package com.speedycart.notification;

public class MailServerException extends RuntimeException {
    public MailServerException(String message, Throwable cause) {
        super(message, cause);
    }
}

// EmailService.java
package com.speedycart.notification;

public interface EmailService {
    // The provider must deduplicate repeated calls with this idempotency key.
    void sendOrderCompleted(OrderCompletedEvent event, String idempotencyKey)
            throws MailServerException;
}

// OrderEventListener.java
package com.speedycart.notification;

import java.time.Duration;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.data.redis.core.StringRedisTemplate;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderEventListener {

    private static final Duration PROCESSING_LOCK_TTL = Duration.ofMinutes(5);
    private static final Duration SENT_TTL = Duration.ofDays(30);

    private final StringRedisTemplate redisTemplate;
    private final EmailService emailService;

    @KafkaListener(
            topics = "order.completed",
            groupId = "email-service",
            containerFactory = "orderKafkaListenerContainerFactory")
    public void onOrderCompleted(OrderCompletedEvent event) {
        validateEvent(event);

        String eventId = event.eventId().toString();
        String sentKey = "email:sent:{" + eventId + "}";
        String lockKey = "email:processing:{" + eventId + "}";

        try {
            if (Boolean.TRUE.equals(redisTemplate.hasKey(sentKey))) {
                log.info("Duplicate event skipped: eventId={}, orderId={}",
                        eventId, event.orderId());
                return;
            }

            Boolean lockAcquired = redisTemplate.opsForValue().setIfAbsent(
                    lockKey, "PROCESSING", PROCESSING_LOCK_TTL);
            if (!Boolean.TRUE.equals(lockAcquired)) {
                if (Boolean.TRUE.equals(redisTemplate.hasKey(sentKey))) {
                    log.info("Duplicate event skipped after lock check: eventId={}",
                            eventId);
                    return;
                }
                throw new EventProcessingInProgressException(eventId);
            }

            try {
                // Recheck after acquiring the lock in case another worker
                // completed immediately before this consumer acquired it.
                if (Boolean.TRUE.equals(redisTemplate.hasKey(sentKey))) {
                    log.info("Event already sent after lock: eventId={}", eventId);
                    return;
                }

                emailService.sendOrderCompleted(event, eventId);
                redisTemplate.opsForValue().set(sentKey, "SENT", SENT_TTL);
                log.info("Order email accepted: eventId={}, orderId={}",
                        eventId, event.orderId());
            } finally {
                // If mail or Redis fails, release the short lock so retry can
                // continue. The lock TTL protects against process crashes.
                redisTemplate.delete(lockKey);
            }
        } catch (DataAccessException exception) {
            log.error("Redis error while processing eventId={}", eventId,
                    exception);
            throw exception;
        } catch (MailServerException exception) {
            log.warn("Mail delivery failed: eventId={}, orderId={}",
                    eventId, event.orderId(), exception);
            throw exception;
        }
    }

    private void validateEvent(OrderCompletedEvent event) {
        if (event == null || event.eventId() == null
                || event.orderId() == null || event.orderId().trim().isEmpty()) {
            throw new InvalidOrderEventException(
                    "eventId and orderId are required");
        }
    }
}
```

```java
// KafkaEmailConsumerConfig.java
package com.speedycart.notification;

import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaEmailConsumerConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderCompletedEvent>
            orderKafkaListenerContainerFactory(
                    ConsumerFactory<String, OrderCompletedEvent> consumerFactory,
                    DefaultErrorHandler emailKafkaErrorHandler) {

        ConcurrentKafkaListenerContainerFactory<String, OrderCompletedEvent>
                factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        factory.setCommonErrorHandler(emailKafkaErrorHandler);
        return factory;
    }

    @Bean
    public DefaultErrorHandler emailKafkaErrorHandler(
            KafkaTemplate<Object, Object> kafkaTemplate) {

        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(
                        kafkaTemplate,
                        (record, exception) -> new TopicPartition(
                                record.topic() + ".DLT", record.partition()));

        // Three retries after the initial delivery attempt, one second apart.
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                recoverer, new FixedBackOff(1_000L, 3L));
        errorHandler.addNotRetryableExceptions(InvalidOrderEventException.class);
        return errorHandler;
    }
}
```

`FixedBackOff(1_000L, 3L)` tạo tối đa ba lần retry sau lần tiêu thụ đầu tiên. Mail server/network và Redis exception là retryable theo mặc định; event schema không hợp lệ được gửi thẳng DLT để không lãng phí retry. DLT phải có topic được tạo sẵn, replication/retention phù hợp và alert theo depth/age. Khi Mail Server hồi phục, một DLQ re-drive worker hoặc thao tác vận hành phải republish record sang `order.completed` với **cùng `eventId`**; DLT không tự gửi lại.

Code cung cấp at-least-once Kafka consumption và idempotency thực dụng. Nếu process crash sau `emailService.sendOrderCompleted` nhưng trước Redis `SENT`, Kafka retry có thể gọi lại. Cùng idempotency key buộc email provider deduplicate. Khi provider không hỗ trợ, cần bảng `EmailDelivery` có unique `eventId`, transactional outbox và reconciliation để đạt mức bảo đảm mạnh hơn.

Test Production: duplicate event, concurrent/rebalance, Redis outage, Mail Server down ba giờ, retry count, DLT publication, DLQ re-drive, crash giữa email success/Redis set, retention/replay, idempotency key propagation, PII log scan và consumer lag/load test.
````

## 6. Kết luận

Quy trình ba bước giúp tách đúng ba câu hỏi khó: chọn broker theo nhu cầu, chịu được outage dài và hiện thực idempotent consumer. Kafka giữ event cho các consumer độc lập; Redis giảm gửi trùng; retry/DLT ngăn một Mail Server lỗi làm chặn toàn bộ consumer. Tuy nhiên, chính idempotency key của provider hoặc email delivery record bền vững mới đóng được khoảng trống crash để tiến gần nhất tới yêu cầu một email cho một đơn hàng.
