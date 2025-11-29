package com.auth.mini_kafka.model;

import lombok.Data;

@Data
public class ConsumerRequest {
    private String topic;
    private int partition;
    private Long offset;
    private int maxMessages = 10;
}
