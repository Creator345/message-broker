package com.example.messagebroker.controller;

import com.example.messagebroker.dto.NackRequest;
import com.example.messagebroker.dto.SendMessageRequest;
import com.example.messagebroker.entity.BrokerMessage;
import com.example.messagebroker.service.ConsumerService;
import com.example.messagebroker.service.ProducerService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * REST API for the message broker.
 *
 * <p>
 * Used both by Java clients and by external workers (Python).
 * </p>
 *
 * <pre>
 * POST   /api/messages                       — publish a message
 * GET    /api/messages/poll?topic=&workerId= — consume one message
 * PUT    /api/messages/{id}/ack              — acknowledge success
 * PUT    /api/messages/{id}/nack             — acknowledge failure
 * GET    /api/messages/{id}                  — inspect a message
 * </pre>
 */
@RestController
@RequestMapping("/api/messages")
@RequiredArgsConstructor
public class MessageController {

    private final ProducerService producer;
    private final ConsumerService consumer;

    // ------------------------------------------------------------------
    // Publish
    // ------------------------------------------------------------------

    /**
     * Publishes a new message.
     *
     * <p>
     * Body example:
     * </p>
     * 
     * <pre>
     * {
     *   "topic":   "tasks",
     *   "payload": "{\"key\":\"value\"}",
     *   "replyTo": "results",        // optional
     *   "delayMs": 5000              // optional
     * }
     * </pre>
     *
     * @return {@code {"id": "<uuid>"}}
     */
    @PostMapping
    public ResponseEntity<Map<String, String>> publish(@RequestBody SendMessageRequest req) {
        UUID correlationId = req.getCorrelationId() != null
                ? UUID.fromString(req.getCorrelationId())
                : null;

        UUID id;
        if (req.getReplyTo() != null) {
            id = producer.sendWithReply(req.getTopic(), req.getPayload(), req.getReplyTo(), correlationId);
        } else if (req.getDelayMs() != null && req.getDelayMs() > 0) {
            id = producer.sendDelayed(req.getTopic(), req.getPayload(), req.getDelayMs());
        } else {
            id = producer.send(req.getTopic(), req.getPayload());
        }

        return ResponseEntity.ok(Map.of("id", id.toString()));
    }

    // ------------------------------------------------------------------
    // Consume
    // ------------------------------------------------------------------

    /**
     * Atomically picks one message from {@code topic}, sets it to PROCESSING
     * and returns it. Returns 204 if no messages are available.
     *
     * @param topic    topic name
     * @param workerId worker identifier (stored in locked_by)
     */
    @GetMapping("/poll")
    public ResponseEntity<BrokerMessage> poll(
            @RequestParam String topic,
            @RequestParam(defaultValue = "http-worker") String workerId) {

        Optional<BrokerMessage> msg = consumer.poll(topic, workerId);
        return msg.map(ResponseEntity::ok)
                .orElse(ResponseEntity.noContent().build());
    }

    // ------------------------------------------------------------------
    // Acknowledge
    // ------------------------------------------------------------------

    /** Marks a message as DONE. */
    @PutMapping("/{id}/ack")
    public ResponseEntity<Void> ack(@PathVariable UUID id) {
        consumer.ack(id);
        return ResponseEntity.ok().build();
    }

    /** Marks a message as RETRY or FAILED and records the error. */
    @PutMapping("/{id}/nack")
    public ResponseEntity<Void> nack(@PathVariable UUID id,
            @RequestBody(required = false) NackRequest req) {
        String error = req != null ? req.getError() : "unknown error";
        consumer.nack(id, error);
        return ResponseEntity.ok().build();
    }

    // ------------------------------------------------------------------
    // Inspect
    // ------------------------------------------------------------------

    /** Returns the current state of a message. */
    @GetMapping("/{id}")
    public ResponseEntity<BrokerMessage> getById(@PathVariable UUID id) {
        return ResponseEntity.of(
                // find without locking — read-only view
                consumer.findById(id));
    }
}
