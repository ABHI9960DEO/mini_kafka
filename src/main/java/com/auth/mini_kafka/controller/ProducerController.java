package com.auth.mini_kafka.controller;

import com.auth.mini_kafka.model.ProduceRequest;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/produce")
public class ProducerController {
    private final BrokerNode brokernode;

    public ProducerController(BroderNode broderNode) {
        this.brokernode = broderNode;
    }

    @PostMapping
    public ResponseEntity<ProduceResponse> produce(@RequestBody ProduceRequest request) {
        ProduceResponse resp = brokernode.appendMessage(request.getTopic());
        return ResponseEntity.ok(resp);
    }
}
