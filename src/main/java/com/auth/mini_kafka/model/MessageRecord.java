package com.auth.mini_kafka.model;

import lombok.Data;

@Data
public class MessageRecord {
    private Long offset;
    private String key;
    private String value;
}
