package com.example.rocketmqdemo.controller;

import com.example.rocketmqdemo.model.OrderEvent;
import com.example.rocketmqdemo.producer.MessageProducer;
import java.util.Map;
import org.springframework.messaging.MessagingException;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** 每个接口对应一个知识点,发送后看控制台日志 */
@RestController
@RequestMapping("/api")
public class DemoController {

    private final MessageProducer producer;

    public DemoController(MessageProducer producer) {
        this.producer = producer;
    }

    @PostMapping("/sync")
    public Map<String, Object> sync(@RequestParam(defaultValue = "hello rocketmq") String msg) {
        return producer.sendSync(msg);
    }

    @PostMapping("/async")
    public String async(@RequestParam(defaultValue = "hello async") String msg) {
        producer.sendAsync(msg);
        return "ok";
    }

    @PostMapping("/oneway")
    public String oneway(@RequestParam(defaultValue = "hello oneway") String msg) {
        producer.sendOneWay(msg);
        return "ok";
    }

    @PostMapping("/batch")
    public Map<String, Object> batch(@RequestParam(defaultValue = "5") int count) {
        return producer.sendBatch(count);
    }

    @PostMapping("/tag")
    public String tag(@RequestParam(defaultValue = "pay") String tag,
                      @RequestParam(defaultValue = "订单消息") String msg) {
        producer.sendTag(tag, msg);
        return "ok";
    }

    @PostMapping("/sql")
    public String sql(@RequestParam(defaultValue = "150") int amount,
                      @RequestParam(defaultValue = "east") String region) {
        producer.sendSql(amount, region);
        return "ok";
    }

    @PostMapping("/orderly")
    public String orderly() {
        producer.sendOrderly();
        return "ok";
    }

    @PostMapping("/delay")
    public String delay(@RequestParam(defaultValue = "订单超时未支付") String msg,
                        @RequestParam(defaultValue = "10") long seconds) {
        producer.sendDelay(msg, seconds);
        return "已发送," + seconds + " 秒后被消费";
    }

    @PostMapping("/delay/level")
    public String delayLevel(@RequestParam(defaultValue = "延迟级别消息") String msg,
                             @RequestParam(defaultValue = "3") int level) {
        producer.sendDelayLevel(msg, level);
        return "已发送,延迟级别 " + level;
    }

    @PostMapping("/tx")
    public String tx(@RequestParam(defaultValue = "commit") String action) {
        return producer.sendTx(action);
    }

    @PostMapping("/cluster")
    public String cluster(@RequestParam(defaultValue = "8") int count) {
        producer.sendCluster(count);
        return "ok";
    }

    @PostMapping("/broadcast")
    public String broadcast(@RequestParam(defaultValue = "配置已更新") String msg) {
        producer.sendBroadcast(msg);
        return "ok";
    }

    @PostMapping("/retry")
    public String retry(@RequestParam(defaultValue = "fail-message") String msg) {
        producer.sendRetry(msg);
        return "ok";
    }

    @PostMapping("/rpc")
    public Map<String, Object> rpc(@RequestParam(defaultValue = "hello") String msg) {
        try {
            return Map.of("request", msg, "reply", producer.rpc(msg));
        } catch (MessagingException e) {
            return Map.of("request", msg, "error", "等待应答超时或发送失败: " + e.getMessage());
        }
    }

    @PostMapping("/order")
    public OrderEvent order() {
        return producer.sendOrder();
    }
}
