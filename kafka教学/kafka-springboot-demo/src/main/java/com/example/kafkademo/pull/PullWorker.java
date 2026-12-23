package com.example.kafkademo.pull;

import static com.example.kafkademo.config.KafkaNames.PULL;

import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 13 原生 KafkaConsumer 拉取 + 自己管理 offset。
 * @KafkaListener 底层就是 Spring 起一个线程循环调用 poll(),这里把这个循环自己写出来:
 * assign 指定分区,seek 定位到自己保存的 offset,poll 取消息,处理完把下一个 offset 存到自己的存储里。
 */
@Component
public class PullWorker {

    private static final Logger log = LoggerFactory.getLogger(PullWorker.class);
    /** 示例 Topic 只有 1 个分区。多分区时每个分区各存一个 offset */
    private static final TopicPartition PARTITION = new TopicPartition(PULL, 0);
    private static final String OFFSET_KEY = PARTITION.toString();

    private final String bootstrapServers;
    private final OffsetStore offsetStore;
    private volatile Thread thread;
    private volatile KafkaConsumer<String, String> consumer;

    public PullWorker(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers, OffsetStore offsetStore) {
        this.bootstrapServers = bootstrapServers;
        this.offsetStore = offsetStore;
    }

    public synchronized void start() {
        if (isRunning()) {
            return;
        }
        consumer = newConsumer();
        thread = new Thread(this::pullLoop, "demo-pull-worker");
        thread.start();
    }

    @PreDestroy
    public synchronized void stop() {
        if (!isRunning()) {
            return;
        }
        // KafkaConsumer 不是线程安全的,wakeup() 是唯一可以从别的线程调用的方法:让正在等待的 poll() 抛 WakeupException
        consumer.wakeup();
        try {
            thread.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** 改写保存的 offset:改小就是重放,改大就是跳过。只能在停止状态下改,否则会被拉取线程覆盖 */
    public synchronized boolean reset(long offset) {
        if (isRunning()) {
            return false;
        }
        offsetStore.save(OFFSET_KEY, offset);
        return true;
    }

    public boolean isRunning() {
        Thread current = thread;
        return current != null && current.isAlive();
    }

    public long savedOffset() {
        return offsetStore.get(OFFSET_KEY);
    }

    /** 分区里现存消息的范围 [最早, 末尾)。积压 = 末尾 - 自己保存的 offset,Kafka 的监控工具看不到这个进度 */
    public long[] offsetRange() {
        try (KafkaConsumer<String, String> probe = newConsumer()) {
            List<TopicPartition> partitions = List.of(PARTITION);
            return new long[]{probe.beginningOffsets(partitions).get(PARTITION), probe.endOffsets(partitions).get(PARTITION)};
        }
    }

    private KafkaConsumer<String, String> newConsumer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        // 没有配 group.id:assign 手动指定分区、offset 又自己存,就完全不需要消费组
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // 保存的 offset 不在分区范围内时怎么办:none = 抛异常让我来决定;earliest / latest = 自动跳到最早 / 末尾
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 8); // 每次 poll 最多返回几条
        return new KafkaConsumer<>(props);
    }

    private void pullLoop() {
        try (KafkaConsumer<String, String> consumer = this.consumer) {
            consumer.assign(List.of(PARTITION)); // 没有重平衡,拉哪个分区自己定
            long offset = savedOffset();
            consumer.seek(PARTITION, offset);    // seek 只是记下位置,不校验;越界要到 poll 时才报
            log.info("[拉取] 开始 {} 起始 offset={}", PARTITION, offset);
            while (true) {
                // 长轮询:没有新消息时最多等 1 秒,有消息立刻返回
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) {
                    continue;
                }
                for (ConsumerRecord<String, String> record : records) {
                    log.info("[拉取] 处理 offset={} value={}", record.offset(), record.value());
                }
                // position() = 下一条要拉的位置。先处理、后保存:中途崩溃最多重复处理这一批,不会丢
                offsetStore.save(OFFSET_KEY, consumer.position(PARTITION));
            }
        } catch (WakeupException e) {
            // stop() 调了 wakeup(),正常退出
        } catch (OffsetOutOfRangeException e) {
            log.error("[拉取] 保存的 offset={} 不在分区范围内(消息已过期删除,或 Topic 被重建),已停止。用 reset 接口改正后再启动",
                    savedOffset());
        } catch (RuntimeException e) {
            log.error("[拉取] 线程异常退出", e);
        }
        log.info("[拉取] 已停止,保存的 offset={}", savedOffset());
    }
}
