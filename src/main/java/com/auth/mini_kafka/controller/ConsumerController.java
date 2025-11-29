package com.auth.mini_kafka.controller;

import com.auth.mini_kafka.model.ConsumerRequest;
import com.auth.mini_kafka.model.MessageRecord;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/consume")
public class ConsumerController {
    private final BrokerNode brokerNode;

    public ConsumerController(BrokerNode brokerNode) {
        this.brokerNode = brokerNode;
    }

    @GetMapping
    public ResponseEntity<List<MessageRecord>> consume(ConsumerRequest request) {
        List<MessageRecord> messageRecordList = brokerNode.readMessages(request.getTopic(), request.getPartition());
        return ResponseEntity.ok(messageRecordList);
    }
}
