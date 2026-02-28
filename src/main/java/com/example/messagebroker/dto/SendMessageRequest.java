package com.example.messagebroker.dto;

import lombok.Data;

@Data
public class SendMessageRequest {
    private String topic;
    private String payload; // JSON string
    private String replyTo; // optional reply topic
    private Long delayMs; // optional delay in milliseconds
    private String correlationId; // optional UUID string
}
