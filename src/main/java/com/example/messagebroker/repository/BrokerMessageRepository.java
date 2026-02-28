package com.example.messagebroker.repository;

import com.example.messagebroker.entity.BrokerMessage;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

public interface BrokerMessageRepository extends JpaRepository<BrokerMessage, UUID> {

    /**
     * Atomically selects the next available message for a given topic and
     * locks the row using FOR UPDATE SKIP LOCKED, preventing other workers
     * from selecting the same message concurrently.
     *
     * <p>
     * Must be called within an active {@code @Transactional} context
     * so the lock is held until the end of the transaction.
     * </p>
     */
    @Transactional
    @Query(value = """
            SELECT *
            FROM broker_messages
            WHERE status IN ('NEW', 'RETRY')
              AND topic = :topic
              AND available_at <= NOW()
            ORDER BY created_at
            FOR UPDATE SKIP LOCKED
            LIMIT 1
            """, nativeQuery = true)
    Optional<BrokerMessage> findAndLockMessage(@Param("topic") String topic);

    /**
     * Resets messages stuck in PROCESSING state (worker died mid-flight).
     *
     * @return number of recovered messages
     */
    @Modifying
    @Transactional
    @Query(value = """
            UPDATE broker_messages
            SET status    = 'RETRY',
                locked_at = NULL,
                locked_by = NULL
            WHERE status = 'PROCESSING'
              AND locked_at < NOW() - INTERVAL '5 minutes'
            """, nativeQuery = true)
    int recoverStuckMessages();

    /**
     * Increments retry_count and moves the message to RETRY or FAILED.
     */
    @Modifying
    @Transactional
    @Query(value = """
            UPDATE broker_messages
            SET retry_count  = retry_count + 1,
                status       = CASE
                                   WHEN retry_count + 1 >= max_retries THEN 'FAILED'
                                   ELSE 'RETRY'
                               END,
                available_at = NOW() + INTERVAL '30 seconds',
                error        = :error
            WHERE id = :id
            """, nativeQuery = true)
    void nack(@Param("id") UUID id, @Param("error") String error);
}
