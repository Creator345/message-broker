package com.example.messagebroker;

import com.example.messagebroker.entity.BrokerMessage;
import com.example.messagebroker.entity.MessageStatus;
import com.example.messagebroker.service.ConsumerService;
import com.example.messagebroker.service.ProducerService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
@TestPropertySource(properties = {
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "spring.flyway.enabled=false"
})
class MessageBrokerApplicationTests {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    ProducerService producer;
    @Autowired
    ConsumerService consumer;

    // -------------------------------------------------------------------------
    // 1. Basic send → poll → ack flow
    // -------------------------------------------------------------------------

    @Test
    void basicSendPollAck() {
        UUID id = producer.send("basic-topic", "{\"msg\":\"hello\"}");

        Optional<BrokerMessage> polled = consumer.poll("basic-topic", "test-worker");
        assertThat(polled).isPresent();
        assertThat(polled.get().getId()).isEqualTo(id);
        assertThat(polled.get().getStatus()).isEqualTo(MessageStatus.PROCESSING);

        consumer.ack(id);

        BrokerMessage done = consumer.findById(id).orElseThrow();
        assertThat(done.getStatus()).isEqualTo(MessageStatus.DONE);
    }

    // -------------------------------------------------------------------------
    // 2. Retry flow: nack increments retry_count
    // -------------------------------------------------------------------------

    @Test
    void nackIncrementsRetryCount() {
        UUID id = producer.send("retry-topic", "{\"msg\":\"fail\"}");

        consumer.poll("retry-topic", "w1");
        consumer.nack(id, "test error");

        BrokerMessage msg = consumer.findById(id).orElseThrow();
        assertThat(msg.getRetryCount()).isEqualTo(1);
        assertThat(msg.getStatus()).isEqualTo(MessageStatus.RETRY);
        assertThat(msg.getError()).isEqualTo("test error");
    }

    // -------------------------------------------------------------------------
    // 3. No double-processing: concurrent workers get distinct messages
    // -------------------------------------------------------------------------

    @Test
    void concurrentWorkersDontDoubleProcess() throws InterruptedException {
        String topic = "concurrent-topic-" + UUID.randomUUID();
        int msgCount = 10;
        int workerCount = 4;

        for (int i = 0; i < msgCount; i++) {
            producer.send(topic, "{\"i\":" + i + "}");
        }

        Set<UUID> processed = ConcurrentHashMap.newKeySet();
        AtomicInteger totalProcessed = new AtomicInteger(0);
        ExecutorService pool = Executors.newFixedThreadPool(workerCount);
        CountDownLatch latch = new CountDownLatch(workerCount);

        for (int w = 0; w < workerCount; w++) {
            final String workerId = "worker-" + w;
            pool.submit(() -> {
                try {
                    Optional<BrokerMessage> msg;
                    while ((msg = consumer.poll(topic, workerId)).isPresent()) {
                        UUID id = msg.get().getId();
                        boolean wasAbsent = processed.add(id);
                        assertThat(wasAbsent).as("Message %s processed twice!", id).isTrue();
                        consumer.ack(id);
                        totalProcessed.incrementAndGet();
                    }
                } finally {
                    latch.countDown();
                }
            });
        }

        pool.shutdown();
        assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();
        assertThat(processed).hasSize(msgCount);
        assertThat(totalProcessed.get()).isEqualTo(msgCount);
    }

    // -------------------------------------------------------------------------
    // 4. Request-reply flow: Java → process → reply topic
    // -------------------------------------------------------------------------

    @Test
    void requestReplyFlow() {
        UUID correlationId = UUID.randomUUID();
        producer.sendWithReply("rpc-request", "{\"value\":42}", "rpc-response", correlationId);

        boolean handled = consumer.processOne("rpc-request", "w1", msg -> msg.getPayload());
        assertThat(handled).isTrue();

        Optional<BrokerMessage> reply = consumer.poll("rpc-response", "reply-reader");
        assertThat(reply).isPresent();
        assertThat(reply.get().getCorrelationId()).isEqualTo(correlationId);
        consumer.ack(reply.get().getId());
    }
}
