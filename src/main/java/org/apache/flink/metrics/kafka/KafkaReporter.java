package org.apache.flink.metrics.kafka;


import org.apache.flink.kafka.shaded.org.apache.kafka.clients.producer.*;
import org.apache.flink.kafka.shaded.org.apache.kafka.common.serialization.StringSerializer;
import org.apache.flink.metrics.*;
import org.apache.flink.metrics.conf.ReporterConfig;
import org.apache.flink.metrics.dto.MetricData;
import org.apache.flink.metrics.reporter.MetricReporter;
import org.apache.flink.metrics.reporter.Scheduled;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.SerializationFeature;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public class KafkaReporter implements MetricReporter, Scheduled {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaReporter.class);

    // 核心组件
    private KafkaProducer<String, String> producer;
    private BlockingQueue<MetricData> metricQueue;
    private ScheduledExecutorService executor;
    private final AtomicBoolean running = new AtomicBoolean(true);

    // 配置和过滤器
    private ReporterConfig config;
    private ObjectMapper objectMapper;

    // 指标存储
    private final Map<Counter, String> counters = new ConcurrentHashMap<>();
    private final Map<Gauge<?>, String> gauges = new ConcurrentHashMap<>();
    private final Map<Histogram, String> histograms = new ConcurrentHashMap<>();
    private final Map<Meter, String> meters = new ConcurrentHashMap<>();

    // 元数据
    private final Map<String, Object> metadata = new ConcurrentHashMap<>();

    // 统计
    private final AtomicLong sentCount = new AtomicLong(0);
    private final AtomicLong failureCount = new AtomicLong(0);
    private final AtomicLong filteredCount = new AtomicLong(0);

    @Override
    public void open(MetricConfig metricConfig) {
        try {
            LOG.info("正在初始化 Kafka Reporter...");
            metadata.put("hostname", InetAddress.getLocalHost().getHostName());
            String[] split = System.getProperty("log.file").split("/");
            metadata.put("appId", split[split.length - 3]);
            metadata.put("containerId", split[split.length - 2]);
            metadata.put("containerRule", split[split.length - 1].split("\\.")[0]);

            // 1. 初始化配置
            this.config = new ReporterConfig(metricConfig);

            // 2. 初始化 JSON 序列化器
            this.objectMapper = createObjectMapper();

            // 3. 初始化队列
            this.metricQueue = new LinkedBlockingQueue<>(config.getQueueCapacity());

            // 4. 创建 Kafka Producer
            this.producer = createKafkaProducer();

            // 5. 启动处理线程
            startProcessingThread();

            LOG.info("Kafka Reporter 初始化成功 - Topic: {}, 队列容量: {}, 批次大小: {}",
                    config.getTopic(), config.getQueueCapacity(), config.getBatchSize());
        } catch (Exception e) {
            LOG.error("Kafka Reporter 初始化失败", e);
            close();
            throw new RuntimeException("Kafka Reporter 初始化失败", e);
        }
    }

    @Override
    public void close() {
        LOG.info("正在关闭 Kafka Reporter...");
        running.set(false);
        try {
            // 1. 停止处理线程
            if (executor != null) {
                executor.shutdown();
                if (!executor.awaitTermination(config.getShutdownTimeout(), TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                }
            }

            // 2. 发送剩余消息
            processRemainingMessages();

            // 3. 关闭 Kafka Producer
            if (producer != null) {
                producer.flush();
                producer.close(Duration.ofSeconds(config.getShutdownTimeout()));
            }

            // 4. 输出统计信息
            LOG.info("Kafka Reporter 关闭完成 - 发送: {}, 失败: {}, 过滤: {}",
                    sentCount.get(), failureCount.get(), filteredCount.get());
        } catch (Exception e) {
            LOG.error("关闭 Kafka Reporter 时发生错误", e);
        }
    }

    @Override
    public void notifyOfAddedMetric(Metric metric, String metricName, MetricGroup group) {
        try {
            String fullMetricName = group.getMetricIdentifier(metricName);
            LOG.info("添加指标:{} {}", metric, fullMetricName);
            Map<String, String> variables = group.getAllVariables();

            if (variables.containsKey("<job_id>")) {
                metadata.put("job_id", variables.get("<job_id>"));
            }
            if (variables.containsKey("<job_name>")) {
                metadata.put("job_name", variables.get("<job_name>"));
            }

            // 用当前指标自身的变量取 job 名；进程级指标（Status.JVM.* 等）此处为 null
            String jobName = variables.get("<job_name>");

            // 逐段裁剪前缀，每一步都做 null 保护，避免任一元数据缺失时该指标在注册阶段被 NPE 丢弃
            String metric_name = fullMetricName;
            Object host = metadata.get("hostname");
            if (host != null) {
                metric_name = metric_name.replace(host.toString().replace(".", "_") + ".", "");
            }
            Object containerRule = metadata.get("containerRule");
            if (containerRule != null) {
                metric_name = metric_name.replace(containerRule + ".", "");
            }
            if (jobName != null) {
                metric_name = metric_name.replace(jobName + ".", "");
            }
            if ("taskmanager".equals(String.valueOf(containerRule))) {
                Object containerId = metadata.get("containerId");
                if (containerId != null) {
                    metric_name = metric_name.replace(containerId + ".", "");
                }
            }
            metadata.put(fullMetricName, metric_name);

            // 存储指标
            storeMetric(metric, fullMetricName);

        } catch (Exception e) {
            LOG.error("添加指标时发生错误: {}", metricName, e);
        }
    }

    @Override
    public void notifyOfRemovedMetric(Metric metric, String metricName, MetricGroup group) {
        try {
            removeMetric(metric);
            LOG.debug("移除指标: {}", metricName);
        } catch (Exception e) {
            LOG.error("移除指标时发生错误: {}", metricName, e);
        }
    }

    @Override
    public void report() {
        if (!running.get()) {
            return;
        }

        try {
            long timestamp = System.currentTimeMillis();
            // 收集所有指标
            collectCounters(timestamp);
            collectGauges(timestamp);
            collectHistograms(timestamp);
            collectMeters(timestamp);

        } catch (Exception e) {
            LOG.error("收集指标时发生错误", e);
        }
    }

    // === 指标收集 ===
    private void collectCounters(long timestamp) {
        counters.forEach((counter, name) -> {
            try {
                MetricData data = new MetricData(name, "counter", counter.getCount(), timestamp, metadata);
                offerMetricData(data);
            } catch (Exception e) {
                LOG.debug("收集计数器指标时发生错误 {}: {}", name, e.getMessage());
            }
        });
    }

    private void collectGauges(long timestamp) {
        gauges.forEach((gauge, name) -> {
            try {
                Object value = gauge.getValue();
                if (value instanceof Number) {
                    MetricData data = new MetricData(name, "gauge", sanitizeNumber(value), timestamp, metadata);
                    offerMetricData(data);
                }
            } catch (Exception e) {
                LOG.debug("收集仪表指标时发生错误 {}: {}", name, e.getMessage());
            }
        });
    }

    private void collectHistograms(long timestamp) {
        histograms.forEach((histogram, name) -> {
            try {
                HistogramStatistics stats = histogram.getStatistics();
                Map<String, Object> histogramData = new HashMap<>();
                histogramData.put("count", stats.size());
                histogramData.put("min", stats.getMin());
                histogramData.put("max", stats.getMax());
                histogramData.put("mean", sanitizeNumber(stats.getMean()));
                histogramData.put("stddev", sanitizeNumber(stats.getStdDev()));
                histogramData.put("p50", sanitizeNumber(stats.getQuantile(0.5)));
                histogramData.put("p95", sanitizeNumber(stats.getQuantile(0.95)));
                histogramData.put("p99", sanitizeNumber(stats.getQuantile(0.99)));

                MetricData data = new MetricData(name, "histogram", histogramData, timestamp, metadata);
                offerMetricData(data);
            } catch (Exception e) {
                LOG.debug("收集直方图指标时发生错误 {}: {}", name, e.getMessage());
            }
        });
    }

    private void collectMeters(long timestamp) {
        meters.forEach((meter, name) -> {
            try {
                Map<String, Object> meterData = new HashMap<>();
                meterData.put("count", meter.getCount());
                meterData.put("rate", sanitizeNumber(meter.getRate()));

                MetricData data = new MetricData(name, "meter", meterData, timestamp, metadata);
                offerMetricData(data);
            } catch (Exception e) {
                LOG.debug("收集计量器指标时发生错误 {}: {}", name, e.getMessage());
            }
        });
    }

    // === 队列管理 ===

    private void offerMetricData(MetricData data) {
        if (!metricQueue.offer(data)) {
            LOG.debug("指标队列已满，丢弃指标: {}", data.getMetricName());
        }
    }

    /**
     * 将 NaN / Infinity 归一化为 null，避免 Jackson 默认（QUOTE_NON_NUMERIC_NUMBERS）
     * 把它们序列化成无意义的 "NaN"/"Infinity" 字符串。
     * 典型来源：Kafka 连接器指标在无样本、或该 subtask 未分配到分区时返回 NaN
     * （如 records-lag-max）；直方图无样本时 mean/stddev/分位数为 0/0=NaN。
     */
    private static Object sanitizeNumber(Object value) {
        if (value instanceof Double) {
            double d = (Double) value;
            return (Double.isNaN(d) || Double.isInfinite(d)) ? null : value;
        }
        if (value instanceof Float) {
            float f = (Float) value;
            return (Float.isNaN(f) || Float.isInfinite(f)) ? null : value;
        }
        return value;
    }

    // === 处理线程 ===

    private void startProcessingThread() {
        this.executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "kafka-reporter-processor");
            t.setDaemon(true);
            return t;
        });

        this.executor.submit(this::processingLoop);
    }

    private void processingLoop() {
        List<MetricData> batch = new ArrayList<>(config.getBatchSize());

        while (running.get()) {
            try {
                // 收集批次
                MetricData data = metricQueue.poll(100, TimeUnit.MILLISECONDS);
                if (data != null) {
                    batch.add(data);

                    // 继续收集直到批次满
                    while (batch.size() < config.getBatchSize()) {
                        data = metricQueue.poll();
                        if (data == null) break;
                        batch.add(data);
                    }

                    // 发送批次
                    sendBatch(batch);
                    batch.clear();
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                LOG.error("处理循环发生错误", e);
                try {
                    Thread.sleep(1000); // 错误后短暂休眠
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    private void sendBatch(List<MetricData> batch) {
        if (batch.isEmpty()) return;

        for (MetricData data : batch) {
            try {
                String key = generateKey(data);
                String value = objectMapper.writeValueAsString(data);

                ProducerRecord<String, String> record = new ProducerRecord<>(config.getTopic(), key, value);

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        LOG.debug("发送指标失败 {}: {}", data.getMetricName(), exception.getMessage());
                        failureCount.incrementAndGet();
                    } else {
                        sentCount.incrementAndGet();
                        LOG.trace("指标 {} 发送成功", data.getMetricName());
                    }
                });

            } catch (Exception e) {
                LOG.error("序列化或发送指标时发生错误 {}: {}", data.getMetricName(), e.getMessage());
                failureCount.incrementAndGet();
            }
        }
    }

    private void processRemainingMessages() {
        List<MetricData> remaining = new ArrayList<>();
        metricQueue.drainTo(remaining);

        if (!remaining.isEmpty()) {
            LOG.info("处理剩余的 {} 条消息", remaining.size());
            sendBatch(remaining);
        }
    }

    // === 工具方法 ===
    private void storeMetric(Metric metric, String name) {
        if (metric instanceof Counter) {
            counters.put((Counter) metric, name);
        } else if (metric instanceof Gauge) {
            gauges.put((Gauge<?>) metric, name);
        } else if (metric instanceof Histogram) {
            histograms.put((Histogram) metric, name);
        } else if (metric instanceof Meter) {
            meters.put((Meter) metric, name);
        }
    }

    private void removeMetric(Metric metric) {
        if (metric instanceof Counter) {
            counters.remove(metric);
        } else if (metric instanceof Gauge) {
            gauges.remove(metric);
        } else if (metric instanceof Histogram) {
            histograms.remove(metric);
        } else if (metric instanceof Meter) {
            meters.remove(metric);
        }
    }


    private String generateKey(MetricData data) {
        return data.getMetricName();
    }

    private ObjectMapper createObjectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.configure(SerializationFeature.FAIL_ON_EMPTY_BEANS, false);
        mapper.configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, true);
        return mapper;
    }

    private KafkaProducer<String, String> createKafkaProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // 基础配置
        props.put(ProducerConfig.ACKS_CONFIG, config.getAcks());
        props.put(ProducerConfig.RETRIES_CONFIG, config.getRetries());
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, config.getProducerBatchSize());
        props.put(ProducerConfig.LINGER_MS_CONFIG, config.getLingerMs());
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, config.getBufferMemory());
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, config.isEnableIdempotence());

        // 压缩配置
        if (config.isEnableCompression()) {
            props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, config.getCompressionType());
        }

        // 自定义 Kafka 配置
        props.putAll(config.getKafkaProperties());

        return new KafkaProducer<>(props);
    }
}




