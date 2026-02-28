package com.example.messagebroker.service;

import com.example.messagebroker.entity.BrokerMessage;
import com.example.messagebroker.entity.MessageStatus;
import com.example.messagebroker.repository.BrokerMessageRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.UUID;

/**
 * Publishes messages to a topic.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ProducerService {

    private final BrokerMessageRepository repository;

    /**
     * Sends a message immediately.
     *
     * @param topic   destination topic
     * @param payload JSON payload string
     * @return id of the created message
     */
    @Transactional
    public UUID send(String topic, String payload) {
        return send(topic, payload, null, null, 0);
    }

    /**
     * Sends a message and expects a reply on {@code replyTo} topic.
     *
     * @param topic         destination topic
     * @param payload       JSON payload string
     * @param replyTo       topic for the response message
     * @param correlationId caller-supplied correlation identifier
     * @return id of the created message
     */
    @Transactional
    public UUID sendWithReply(String topic, String payload, String replyTo, UUID correlationId) {
        return send(topic, payload, replyTo, correlationId, 0);
    }

    /**
     * Sends a message that becomes available after {@code delayMs} milliseconds.
     *
     * @param topic   destination topic
     * @param payload JSON payload string
     * @param delayMs delay in milliseconds before the message can be picked up
     * @return id of the created message
     */
    @Transactional
    public UUID sendDelayed(String topic, String payload, long delayMs) {
        return send(topic, payload, null, null, delayMs);
    }

    // -------------------------------------------------------------------------

    private UUID send(String topic, String payload, String replyTo, UUID correlationId, long delayMs) {
        BrokerMessage msg = BrokerMessage.builder()
                .id(UUID.randomUUID())
                .topic(topic)
                .payload(payload)
                .status(MessageStatus.NEW)
                .createdAt(LocalDateTime.now())
                .availableAt(LocalDateTime.now().plusNanos(delayMs * 1_000_000L))
                .replyTo(replyTo)
                .correlationId(correlationId)
                .retryCount(0)
                .maxRetries(3)
                .build();

        repository.save(msg);
        log.debug("Message sent: id={}, topic={}", msg.getId(), topic);
        return msg.getId();
    }
}
