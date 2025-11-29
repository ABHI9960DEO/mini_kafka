package com.auth.mini_kafka.broker;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class TopicManager {
    static class TopicMeta {
        final String name;
        final int;
    }
    private final Map<String, TopicMeta> topics = new ConcurrentHashMap<>();

    public void createTopicIfMissing(String topic, int partitions, String baseDir) {
        topics.computeIfAbsent(topic, t-> {TopicMeta m = new TopicMeta(t, partitions, baseDir);
                                                        m.init();
                    return m;
        });
    }

    public int pickPartition(String topic, String key) {
        TopicMeta m = topics.get(topic);
        if (m == null) {
            return (int) (m.nextRoundRobin.getAndIncreament() % m.partitions);
        } else {
            return Math.abs(key.hashCode()) % m.partitions;
        }
    }

    public long appendToPartition(String topic, int partition, String key, String value) {
        TopicMeta m = topic.get(topic);
        return m.append(partition, key, value);
    }

}
