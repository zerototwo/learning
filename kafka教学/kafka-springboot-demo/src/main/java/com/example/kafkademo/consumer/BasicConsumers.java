package com.example.kafkademo.consumer;

import static com.example.kafkademo.config.KafkaNames.*;

import com.example.kafkademo.model.OrderEvent;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** 基础消费:基础收发 / 消息头 / Key 与分区 / 消费组 / JSON 对象 */
@Component
public class BasicConsumers {

    private static final Logger log = LoggerFactory.getLogger(BasicConsumers.class);

    // 1 基础消费:ConsumerRecord 包含完整信息——分区、偏移量、key、value、消息头、时间戳
    @KafkaListener(topics = SIMPLE, groupId = "simple-group")
    public void simple(ConsumerRecord<String, String> record) {
        List<String> headers = new ArrayList<>();
        for (Header h : record.headers()) {
            headers.add(h.key() + "=" + new String(h.value(), StandardCharsets.UTF_8));
        }
        log.info("[Simple] partition={} offset={} key={} value={} headers={}",
                record.partition(), record.offset(), record.key(), record.value(), headers);
    }

    // 2 Key 与分区:concurrency=3 启动 3 个消费线程,3 个分区各由一个线程负责。
    //   观察日志:同一个订单的消息总是同一个 partition、同一个线程,且"第 N 步"按顺序出现。
    @KafkaListener(topics = KEY, groupId = "key-group", concurrency = "3")
    public void key(ConsumerRecord<String, String> record) {
        log.info("[Key] thread={} partition={} offset={} key={} value={}",
                Thread.currentThread().getName(), record.partition(), record.offset(), record.key(), record.value());
    }

    // 3 消费组:
    //   - 同一个组(group-A)里的两个消费者"分摊"分区:每条消息只被组内一个消费者处理
    //   - 不同的组(group-A 与 group-B)互不影响:每个组都会收到全部消息
    @KafkaListener(id = "groupA-1", topics = GROUP, groupId = "group-A")
    public void groupA1(ConsumerRecord<String, String> record) {
        log.info("[组A-消费者1] partition={} offset={} value={}", record.partition(), record.offset(), record.value());
    }

    @KafkaListener(id = "groupA-2", topics = GROUP, groupId = "group-A")
    public void groupA2(ConsumerRecord<String, String> record) {
        log.info("[组A-消费者2] partition={} offset={} value={}", record.partition(), record.offset(), record.value());
    }

    @KafkaListener(id = "groupB", topics = GROUP, groupId = "group-B")
    public void groupB(ConsumerRecord<String, String> record) {
        log.info("[组B-独立消费者] partition={} offset={} value={}", record.partition(), record.offset(), record.value());
    }

    // 6 JSON 对象:使用 orderListenerFactory,value 自动反序列化为 OrderEvent
    @KafkaListener(topics = ORDER, groupId = "order-group", containerFactory = "orderListenerFactory")
    public void order(ConsumerRecord<String, OrderEvent> record) {
        log.info("[Order] partition={} offset={} key={} order={}",
                record.partition(), record.offset(), record.key(), record.value());
    }
}
