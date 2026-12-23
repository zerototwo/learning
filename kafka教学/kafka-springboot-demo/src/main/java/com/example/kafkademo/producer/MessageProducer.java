package com.example.kafkademo.producer;

import static com.example.kafkademo.config.KafkaNames.*;

import com.example.kafkademo.model.OrderEvent;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

/** 所有发送逻辑集中在这里,Controller 只负责接收请求 */
@Service
public class MessageProducer {

    private static final Logger log = LoggerFactory.getLogger(MessageProducer.class);

    private final KafkaTemplate<String, String> template;
    private final KafkaTemplate<String, OrderEvent> orderTemplate;
    private final KafkaTemplate<String, String> txTemplate;

    public MessageProducer(KafkaTemplate<String, String> template,
                           KafkaTemplate<String, OrderEvent> orderTemplate,
                           @Qualifier("txKafkaTemplate") KafkaTemplate<String, String> txTemplate) {
        this.template = template;
        this.orderTemplate = orderTemplate;
        this.txTemplate = txTemplate;
    }

    /** 1 异步发送 + 回调:send 立刻返回 Future,结果在回调里处理(生产环境最常用) */
    public void sendAsync(String msg) {
        template.send(SIMPLE, msg).whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("[发送失败] {}", msg, ex);
            } else {
                RecordMetadata md = result.getRecordMetadata();
                log.info("[发送成功] topic={} partition={} offset={}", md.topic(), md.partition(), md.offset());
            }
        });
    }

    /** 2 同步发送:get() 阻塞等待 Broker 确认,可靠但吞吐低 */
    public Map<String, Object> sendSync(String msg) throws Exception {
        return describe(template.send(SIMPLE, msg).get(5, TimeUnit.SECONDS));
    }

    /** 3 消息头:携带 traceId 之类的元数据,不污染消息体 */
    public void sendWithHeaders(String msg, String traceId) {
        ProducerRecord<String, String> record = new ProducerRecord<>(SIMPLE, null, "headers-key", msg,
                List.of(new RecordHeader("traceId", traceId.getBytes(StandardCharsets.UTF_8))));
        template.send(record);
    }

    /**
     * 4 Key 决定分区:分区 = hash(key) % 分区数。同一个 key 永远进同一个分区,分区内有序。
     * 4 个订单各发 count 条:order-A 落在分区 2,order-D 落在分区 1,order-B 和 order-C 共用分区 0
     * (key 的数量多于分区数时必然有 key 共用分区)。每个订单自己的消息保持先后顺序,不同订单之间不保证。
     */
    public void sendWithKey(int count) {
        for (int seq = 1; seq <= count; seq++) {
            for (String order : new String[]{"order-A", "order-B", "order-C", "order-D"}) {
                template.send(KEY, order, order + " 第" + seq + "步");
            }
        }
    }

    /** 5 消费组:用不同 key 把消息打散到 3 个分区 */
    public void sendToGroup(int count) {
        for (int i = 0; i < count; i++) {
            template.send(GROUP, "k" + i, "消息-" + i);
        }
    }

    /** 6 JSON 对象:key 用订单号 */
    public OrderEvent sendOrder() {
        OrderEvent order = new OrderEvent(UUID.randomUUID().toString().substring(0, 8),
                "user-1001", new BigDecimal("99.90"), "CREATED");
        orderTemplate.send(ORDER, order.orderId(), order);
        return order;
    }

    /** 7 手动提交 */
    public void sendManual(String msg) {
        template.send(MANUAL, msg);
    }

    /** 8 批量消费:短时间内发很多条,消费者按批拉取 */
    public void sendBatch(int count) {
        for (int i = 1; i <= count; i++) {
            template.send(BATCH, "批量消息-" + i);
        }
    }

    /** 9 重试 + 死信:内容包含 fail 时消费者抛异常 */
    public void sendRetry(String msg) {
        template.send(RETRY, msg);
    }

    /**
     * 10 事务:同时写 TX_A 和 TX_B,要么都成功要么都不可见。
     * fail=true 时中途抛异常,事务回滚(abort),read_committed 的消费者什么都收不到。
     */
    public void sendInTransaction(boolean fail) {
        txTemplate.executeInTransaction(ops -> {
            ops.send(TX_A, "订单创建");
            ops.send(TX_B, "库存扣减");
            if (fail) {
                // 先 flush,让消息真正写入 Broker 再回滚,对照组(read_uncommitted)才能读到"已写入但被回滚"的消息。
                // 不 flush 的话,消息还在客户端缓冲区里就被丢弃,根本到不了 Broker,两个消费者都收不到。
                ops.flush();
                throw new IllegalStateException("模拟事务中途失败");
            }
            return true;
        });
    }

    /** 11 重读 */
    public void sendReplay(String msg) {
        template.send(REPLAY, msg);
    }

    /** 12 日志压缩:3 个 key,每个写 5 个版本,压缩后每个 key 只剩 v5 */
    public void sendCompact() {
        for (int version = 1; version <= 5; version++) {
            for (String key : new String[]{"user-1", "user-2", "user-3"}) {
                template.send(COMPACT, key, "v" + version);
            }
        }
    }

    /** 13 原生拉取:往单分区 Topic 发 count 条,返回最后一条的位置 */
    public Map<String, Object> sendPull(int count) throws Exception {
        CompletableFuture<SendResult<String, String>> last = null;
        for (int i = 1; i <= Math.max(count, 1); i++) {
            last = template.send(PULL, "拉取消息-" + i);
        }
        return describe(last.get(5, TimeUnit.SECONDS));
    }

    private static Map<String, Object> describe(SendResult<String, String> result) {
        RecordMetadata md = result.getRecordMetadata();
        return Map.of("topic", md.topic(), "partition", md.partition(), "offset", md.offset());
    }
}
