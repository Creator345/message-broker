package com.example.messagebroker.service;

import com.example.messagebroker.entity.BrokerMessage;
import com.example.messagebroker.entity.MessageStatus;
import com.example.messagebroker.repository.BrokerMessageRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

/**
 * Consumes messages from a topic.
 *
 * <p>
 * Polling is driven externally (e.g. from a scheduler).
 * Use {@link #poll} + {@link #ack} / {@link #nack}, or use
 * {@link #processOne} which combines all three steps.
 * </p>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ConsumerService {

    private final BrokerMessageRepository repository;
    private final ProducerService producer;

    /**
     * Atomically picks and locks one message from {@code topic}.
     * Sets status to {@code PROCESSING}. The lock is released at the
     * end of the transaction started inside this method.
     *
     * @return the locked message, or empty if no messages available
     */
    @Transactional
    public Optional<BrokerMessage> poll(String topic, String workerId) {
        Optional<BrokerMessage> opt = repository.findAndLockMessage(topic);
        opt.ifPresent(msg -> {
            msg.setStatus(MessageStatus.PROCESSING);
            msg.setLockedAt(LocalDateTime.now());
            msg.setLockedBy(workerId);
            repository.save(msg);
            log.debug("Message polled: id={}, topic={}, worker={}", msg.getId(), topic, workerId);
        });
        return opt;
    }

    /**
     * Marks a message as {@code DONE}.
     */
    @Transactional
    public void ack(UUID id) {
        repository.findById(id).ifPresent(msg -> {
            msg.setStatus(MessageStatus.DONE);
            msg.setLockedAt(null);
            msg.setLockedBy(null);
            repository.save(msg);
            log.debug("Message acked: id={}", id);
        });
    }

    /**
     * Marks a message as {@code RETRY} or {@code FAILED} depending on retry_count.
     */
    @Transactional
    public void nack(UUID id, String error) {
        repository.nack(id, error);
        log.debug("Message nacked: id={}, error={}", id, error);
    }

    /**
     * Returns a message by id without locking it (read-only).
     */
    @Transactional(readOnly = true)
    public Optional<BrokerMessage> findById(UUID id) {
        return repository.findById(id);
    }

    /**
     * Convenience method: poll → handle → ack/nack in one call.
     *
     * <p>
     * The {@code handler} receives the message payload and returns
     * an optional reply payload (may return {@code null} to skip reply).
     * If {@code replyTo} is set on the message, the return value is
     * published as a new message on that topic.
     * </p>
     *
     * @param topic    topic to consume from
     * @param workerId identifier of the consuming worker instance
     * @param handler  business logic; receives payload JSON, returns reply JSON or
     *                 null
     * @return {@code true} if a message was processed
     */
    @Transactional
    public boolean processOne(String topic, String workerId, Function<BrokerMessage, String> handler) {
        Optional<BrokerMessage> opt = poll(topic, workerId);
        if (opt.isEmpty()) {
            return false;
        }
        BrokerMessage msg = opt.get();
        try {
            String reply = handler.apply(msg);
            if (reply != null && msg.getReplyTo() != null) {
                producer.sendWithReply(msg.getReplyTo(), reply, null, msg.getCorrelationId());
            }
            ack(msg.getId());
        } catch (Exception ex) {
            log.warn("Handler failed for message id={}: {}", msg.getId(), ex.getMessage());
            nack(msg.getId(), ex.getMessage());
        }
        return true;
    }
}
