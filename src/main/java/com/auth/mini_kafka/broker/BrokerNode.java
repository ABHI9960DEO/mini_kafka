package com.auth.mini_kafka.broker;

import com.auth.mini_kafka.model.MessageRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;

@Component
public class BrokerNode {
    @Value("${minikafka.data.dir}")
    private String dir;

    @Value("${minikafka.partition.default}")
    private int defaultPartition;

    private final TopicManager topicManager new TopicManager<>();

    public void init() throws IOException {
        Path p = Paths.get(dir);

        if(!Files.exists(p)) Files.createDirectories(p);
    }

    public ProducerResponse appendMessage(String topic, String key, String value) {
        topicManager.createTopicIfMissing(topic, defaultPartition, dir);

        int partition = topicManager.pickPartition(topic, key);
        Long offset = topicManager.appendToPartition(topic, partition, key, value);
        ProduceResponse resp = new ProducerResponse();
        resp.setTopic(topic);
        resp.setPartition(partition);
        resp.setOffset(offset);

        return resp;
    }

    public List<MessageRecord> readMessage(String topic, int partition, Long offset, int maxMessage) {
        return topicManager.readFromPartition(topic, partition, offset, maxMessage);
    }
}
