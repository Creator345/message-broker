package com.example.messagebroker.scheduler;

import com.example.messagebroker.repository.BrokerMessageRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Periodically recovers messages that are stuck in PROCESSING state
 * (e.g. the worker that locked them crashed or timed out).
 *
 * <p>
 * A message is considered stuck when its {@code locked_at} timestamp
 * is older than 5 minutes. It is moved back to {@code RETRY} so another
 * worker can pick it up.
 * </p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RecoveryScheduler {

    private final BrokerMessageRepository repository;

    /**
     * Default: runs every 60 seconds. Override via
     * {@code broker.recovery-interval-ms} in application.properties.
     */
    @Scheduled(fixedDelayString = "${broker.recovery-interval-ms:60000}")
    public void recoverStuckMessages() {
        int count = repository.recoverStuckMessages();
        if (count > 0) {
            log.warn("Recovered {} stuck PROCESSING message(s) back to RETRY", count);
        }
    }
}
