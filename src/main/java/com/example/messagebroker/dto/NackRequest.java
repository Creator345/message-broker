package com.example.messagebroker.dto;

import lombok.Data;

@Data
public class NackRequest {
    private String error;
}
