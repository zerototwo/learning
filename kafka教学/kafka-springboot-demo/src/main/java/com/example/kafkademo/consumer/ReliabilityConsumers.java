package com.example.kafkademo.consumer;

import static com.example.kafkademo.config.KafkaNames.*;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.PartitionOffset;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

/** 可靠性与进阶:手动提交 / 批量 / 重试与死信 / 事务 / 重读 */
@Component
public class ReliabilityConsumers {

    private static final Logger log = LoggerFactory.getLogger(ReliabilityConsumers.class);

    // 7 手动提交偏移量:处理成功才 acknowledge,偏移量才会写回 Kafka。
    //   包含 bad 的消息用 nack 让消息 2 秒后重新投递,最多重试 3 次后放弃(避免无限循环)。
    private final Map<String, Integer> attempts = new ConcurrentHashMap<>();

    @KafkaListener(topics = MANUAL, groupId = "manual-group", containerFactory = "manualAckFactory")
    public void manual(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String id = record.partition() + "-" + record.offset();
        if (record.value().contains("bad")) {
            int n = attempts.merge(id, 1, Integer::sum);
            if (n < 3) {
                log.warn("[Manual] 处理失败,第{}次,2 秒后重新投递: {}", n, record.value());
                ack.nack(Duration.ofSeconds(2));
                return;
            }
            attempts.remove(id);
            log.error("[Manual] 连续失败 {} 次,放弃并提交偏移量: {}", n, record.value());
        } else {
            log.info("[Manual] 处理成功: {}", record.value());
        }
        ack.acknowledge();
    }

    // 8 批量消费:max.poll.records=5 限制每次最多拉 5 条,发 20 条会看到分成多批
    @KafkaListener(topics = BATCH, groupId = "batch-group", containerFactory = "batchFactory",
            properties = "max.poll.records=5")
    public void batch(List<String> messages) {
        log.info("[Batch] 本批收到 {} 条: {}", messages.size(), messages);
    }

    // 9 重试 + 死信:抛异常 -> 错误处理器(KafkaConfig.errorHandler)每隔 1 秒重试,共 3 次 -> 发到 demo.retry.DLT
    @KafkaListener(topics = RETRY, groupId = "retry-group")
    public void retry(String msg) {
        log.info("[Retry] 开始处理: {}", msg);
        if (msg.contains("fail")) {
            throw new IllegalStateException("模拟业务异常: " + msg);
        }
        log.info("[Retry] 处理成功: {}", msg);
    }

    // 死信消费:死信消息头里带有原 Topic、分区、偏移量和异常信息,方便排查
    @KafkaListener(topics = RETRY_DLT, groupId = "dlt-group")
    public void deadLetter(ConsumerRecord<String, String> record) {
        log.warn("[死信] value={} 原topic={} 原partition={} 原offset={} 异常={}",
                record.value(),
                header(record, KafkaHeaders.DLT_ORIGINAL_TOPIC),
                header(record, KafkaHeaders.DLT_ORIGINAL_PARTITION),
                header(record, KafkaHeaders.DLT_ORIGINAL_OFFSET),
                header(record, KafkaHeaders.DLT_EXCEPTION_MESSAGE));
    }

    // 10 事务:read_committed 只能读到已提交事务的消息;事务回滚的消息读不到
    @KafkaListener(topics = {TX_A, TX_B}, groupId = "tx-committed-group",
            properties = "isolation.level=read_committed")
    public void txCommitted(ConsumerRecord<String, String> record) {
        log.info("[事务-read_committed] topic={} value={}", record.topic(), record.value());
    }

    // 对照组:默认的 read_uncommitted 会读到回滚事务里的消息(Kafka 里它们仍然存在于日志中,只是被标记为 aborted)
    @KafkaListener(topics = {TX_A, TX_B}, groupId = "tx-uncommitted-group",
            properties = "isolation.level=read_uncommitted")
    public void txUncommitted(ConsumerRecord<String, String> record) {
        log.info("[事务-read_uncommitted] topic={} value={}", record.topic(), record.value());
    }

    // 11 重读:手动指定分区和起始偏移量,每次应用启动都从 offset 0 开始读,
    //    且不加入消费组(没有再均衡)。适合数据修复、重新计算等场景。
    @KafkaListener(id = "replayListener", groupId = "replay-group",
            topicPartitions = @TopicPartition(topic = REPLAY,
                    partitionOffsets = @PartitionOffset(partition = "0", initialOffset = "0")))
    public void replay(ConsumerRecord<String, String> record) {
        log.info("[Replay] offset={} value={}", record.offset(), record.value());
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        Header h = record.headers().lastHeader(name);
        if (h == null) {
            return null;
        }
        byte[] v = h.value();
        // 偏移量、分区号是二进制整数,异常信息等是字符串
        if (KafkaHeaders.DLT_ORIGINAL_PARTITION.equals(name) && v.length == 4) {
            return String.valueOf(ByteBuffer.wrap(v).getInt());
        }
        if (KafkaHeaders.DLT_ORIGINAL_OFFSET.equals(name) && v.length == 8) {
            return String.valueOf(ByteBuffer.wrap(v).getLong());
        }
        return new String(v, StandardCharsets.UTF_8);
    }
}
