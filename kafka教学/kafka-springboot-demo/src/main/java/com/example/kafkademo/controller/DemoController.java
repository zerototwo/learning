package com.example.kafkademo.controller;

import com.example.kafkademo.config.KafkaNames;
import com.example.kafkademo.model.OrderEvent;
import com.example.kafkademo.producer.MessageProducer;
import java.util.Map;
import java.util.TreeMap;
import org.apache.kafka.clients.admin.TopicDescription;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** 每个接口对应一个知识点,发送后看控制台日志 */
@RestController
@RequestMapping("/api")
public class DemoController {

    private final MessageProducer producer;
    private final KafkaAdmin kafkaAdmin;

    public DemoController(MessageProducer producer, KafkaAdmin kafkaAdmin) {
        this.producer = producer;
        this.kafkaAdmin = kafkaAdmin;
    }

    @PostMapping("/simple")
    public String simple(@RequestParam(defaultValue = "hello kafka") String msg) {
        producer.sendAsync(msg);
        return "ok";
    }

    @PostMapping("/simple/sync")
    public Map<String, Object> simpleSync(@RequestParam(defaultValue = "hello kafka") String msg) throws Exception {
        return producer.sendSync(msg);
    }

    @PostMapping("/headers")
    public String headers(@RequestParam(defaultValue = "hello headers") String msg,
                          @RequestParam(defaultValue = "trace-001") String traceId) {
        producer.sendWithHeaders(msg, traceId);
        return "ok";
    }

    @PostMapping("/key")
    public String key(@RequestParam(defaultValue = "3") int count) {
        producer.sendWithKey(count);
        return "ok";
    }

    @PostMapping("/group")
    public String group(@RequestParam(defaultValue = "9") int count) {
        producer.sendToGroup(count);
        return "ok";
    }

    @PostMapping("/order")
    public OrderEvent order() {
        return producer.sendOrder();
    }

    @PostMapping("/manual")
    public String manual(@RequestParam(defaultValue = "bad-message") String msg) {
        producer.sendManual(msg);
        return "ok";
    }

    @PostMapping("/batch")
    public String batch(@RequestParam(defaultValue = "20") int count) {
        producer.sendBatch(count);
        return "ok";
    }

    @PostMapping("/retry")
    public String retry(@RequestParam(defaultValue = "fail-message") String msg) {
        producer.sendRetry(msg);
        return "ok";
    }

    @PostMapping("/tx")
    public String tx(@RequestParam(defaultValue = "false") boolean fail) {
        try {
            producer.sendInTransaction(fail);
            return "事务已提交";
        } catch (RuntimeException e) {
            return "事务已回滚: " + e.getMessage();
        }
    }

    @PostMapping("/replay")
    public String replay(@RequestParam(defaultValue = "replay 消息") String msg) {
        producer.sendReplay(msg);
        return "ok";
    }

    @PostMapping("/compact")
    public String compact() {
        producer.sendCompact();
        return "ok";
    }

    /** 查看所有 Topic 的分区数 */
    @GetMapping("/topics")
    public Map<String, Integer> topics() {
        Map<String, Integer> result = new TreeMap<>();
        Map<String, TopicDescription> desc = kafkaAdmin.describeTopics(KafkaNames.ALL.toArray(new String[0]));
        desc.forEach((name, d) -> result.put(name, d.partitions().size()));
        return result;
    }
}
