package com.auth.mini_kafka.model;


import lombok.Data;

@Data
public class ProduceRequest {
    private String topic;
    private String key;
    private String value;
}
