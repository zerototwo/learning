package com.example.rabbitdemo.controller;

import static com.example.rabbitdemo.config.RabbitNames.PRIORITY_LISTENER_ID;

import com.example.rabbitdemo.producer.MessageProducer;
import java.util.Map;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** 每个接口对应一个知识点,发送后到控制台看日志、到 http://localhost:15672 看队列 */
@RestController
@RequestMapping("/api")
public class DemoController {

    private final MessageProducer producer;
    private final RabbitListenerEndpointRegistry registry;

    public DemoController(MessageProducer producer, RabbitListenerEndpointRegistry registry) {
        this.producer = producer;
        this.registry = registry;
    }

    @PostMapping("/simple")
    public String simple(@RequestParam(defaultValue = "hello rabbitmq") String msg) {
        producer.sendSimple(msg);
        return "ok";
    }

    @PostMapping("/work")
    public String work(@RequestParam(defaultValue = "10") int count) {
        producer.sendWork(count);
        return "ok";
    }

    @PostMapping("/fanout")
    public String fanout(@RequestParam(defaultValue = "系统通知") String msg) {
        producer.sendFanout(msg);
        return "ok";
    }

    @PostMapping("/direct")
    public String direct(@RequestParam(defaultValue = "error") String key,
                         @RequestParam(defaultValue = "direct 消息") String msg) {
        producer.sendDirect(key, msg);
        return "ok";
    }

    @PostMapping("/topic")
    public String topic(@RequestParam(defaultValue = "order.pay") String key) {
        producer.sendTopic(key);
        return "ok";
    }

    @PostMapping("/headers")
    public String headers(@RequestParam(defaultValue = "vip") String type,
                          @RequestParam(defaultValue = "gold") String level) {
        producer.sendHeaders(type, level);
        return "ok";
    }

    @PostMapping("/ttl")
    public String ttl(@RequestParam(defaultValue = "会过期的消息") String msg) {
        producer.sendTtl(msg);
        return "ok";
    }

    @PostMapping("/delay")
    public String delay(@RequestParam(defaultValue = "订单超时未支付") String msg,
                        @RequestParam(defaultValue = "5") int seconds) {
        producer.sendDelay(msg, seconds);
        return "ok";
    }

    @PostMapping("/retry")
    public String retry(@RequestParam(defaultValue = "fail-message") String msg) {
        producer.sendRetry(msg);
        return "ok";
    }

    @PostMapping("/manual")
    public String manual(@RequestParam(defaultValue = "bad-message") String msg) {
        producer.sendManual(msg);
        return "ok";
    }

    @PostMapping("/priority/send")
    public String prioritySend() {
        producer.sendPriority();
        return "已发送 5 条消息,此时消费者未启动,请调用 /api/priority/start";
    }

    @PostMapping("/priority/start")
    public String priorityStart() {
        registry.getListenerContainer(PRIORITY_LISTENER_ID).start();
        return "优先级消费者已启动";
    }

    @PostMapping("/quorum")
    public String quorum(@RequestParam(defaultValue = "quorum 消息") String msg) {
        producer.sendQuorum(msg);
        return "ok";
    }

    @PostMapping("/rpc")
    public Map<String, Object> rpc(@RequestParam(defaultValue = "hello") String msg) {
        Object reply = producer.rpc(msg);
        return Map.of("request", msg, "reply", String.valueOf(reply));
    }

    @PostMapping("/idempotent")
    public String idempotent(@RequestParam(defaultValue = "order-1") String id) {
        producer.sendIdempotent(id);
        return "ok";
    }

    @PostMapping("/confirm")
    public String confirm(@RequestParam(defaultValue = "ok") String scenario) {
        producer.sendConfirm(scenario);
        return "ok";
    }
}
