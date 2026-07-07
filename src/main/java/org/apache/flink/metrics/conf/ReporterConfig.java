package org.apache.flink.metrics.conf;

import org.apache.flink.metrics.MetricConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * ReporterConfig 类用于配置 Flink Metrics Reporter 的相关参数。
 */
public class ReporterConfig {
    private static final Logger log = LoggerFactory.getLogger(ReporterConfig.class);
    private final MetricConfig config;

    public ReporterConfig(MetricConfig config) {
        this.config = config;
    }

    // === 基础配置 ===
    public String getTopic() {
        return config.getString("topic", "flink-metrics");
    }

    public String getBootstrapServers() {
        return config.getString("bootstrap.servers", "localhost:9092");
    }

    // === 队列配置 ===
    public int getQueueCapacity() {
        return config.getInteger("queue.capacity", 5000);
    }

    public int getBatchSize() {
        return config.getInteger("batch.size", 500);
    }

    // === 过滤配置 ===
    public String getFilterIncludes() {
        return config.getString("filter.includes", "");
    }

    public String getFilterExcludes() {
        return config.getString("filter.excludes", "");
    }

    // === Kafka 配置 ===
    public String getAcks() {
        return config.getString("acks", "1");
    }

    public int getRetries() {
        return config.getInteger("retries", 3);
    }

    public int getProducerBatchSize() {
        return config.getInteger("producer.batch.size", 16384);
    }

    public int getLingerMs() {
        return config.getInteger("producer.linger.ms", 5);
    }

    public long getBufferMemory() {
        return config.getLong("producer.buffer.memory", 33554432L);
    }

    public boolean isEnableIdempotence() {
        return config.getBoolean("enable.idempotence", true);
    }

    public boolean isEnableCompression() {
        return config.getBoolean("enable.compression", false);
    }

    public String getCompressionType() {
        return config.getString("compression.type", "lz4");
    }

    // === 其他配置 ===
    public int getShutdownTimeout() {
        return config.getInteger("shutdown.timeout", 10);
    }

    public Properties getKafkaProperties() {
        Properties props = new Properties();
        props.put("client.id", System.getenv("CONTAINER_ID"));
        // 获取所有以 "producer." 开头的配置
        for (Object conf : config.keySet()) {
            String key = conf.toString();
            if (key.startsWith("producer.")) {
                props.put(key.substring(9), config.getString(key, ""));
            }
        }
        return props;
    }
}