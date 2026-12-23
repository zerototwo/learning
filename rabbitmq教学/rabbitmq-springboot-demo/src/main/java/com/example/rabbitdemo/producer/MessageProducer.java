package com.example.rabbitdemo.producer;

import static com.example.rabbitdemo.config.RabbitNames.*;

import com.example.rabbitdemo.model.OrderMessage;
import java.math.BigDecimal;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

/** 所有发送逻辑集中在这里,Controller 只负责接收请求 */
@Service
public class MessageProducer {

    private static final Logger log = LoggerFactory.getLogger(MessageProducer.class);

    private final RabbitTemplate rabbitTemplate;

    public MessageProducer(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    /** 1 简单模式:默认交换机 "",routingKey = 队列名 */
    public void sendSimple(String msg) {
        rabbitTemplate.convertAndSend("", SIMPLE_QUEUE, msg);
    }

    /** 2 工作队列:连续发 N 条,观察多个消费者如何分摊 */
    public void sendWork(int count) {
        for (int i = 1; i <= count; i++) {
            rabbitTemplate.convertAndSend("", WORK_QUEUE, "任务-" + i);
        }
    }

    /** 3 Fanout */
    public void sendFanout(String msg) {
        rabbitTemplate.convertAndSend(FANOUT_EXCHANGE, "", msg);
    }

    /** 4 Direct */
    public void sendDirect(String key, String msg) {
        rabbitTemplate.convertAndSend(DIRECT_EXCHANGE, key, msg);
    }

    /** 5 Topic:发送一个对象(JSON 序列化) */
    public void sendTopic(String key) {
        OrderMessage order = new OrderMessage(UUID.randomUUID().toString().substring(0, 8),
                "user-1001", new BigDecimal("99.90"), "routingKey=" + key);
        rabbitTemplate.convertAndSend(TOPIC_EXCHANGE, key, order);
    }

    /** 6 Headers:routingKey 为空,靠消息头匹配 */
    public void sendHeaders(String type, String level) {
        rabbitTemplate.convertAndSend(HEADERS_EXCHANGE, "", "headers 消息 type=" + type + " level=" + level, m -> {
            m.getMessageProperties().setHeader("type", type);
            m.getMessageProperties().setHeader("level", level);
            return m;
        });
    }

    /** 8 发到 TTL 队列:没有消费者,10 秒后过期进入死信队列;连发 6 条以上可观察 maxLength 溢出 */
    public void sendTtl(String msg) {
        rabbitTemplate.convertAndSend("", TTL_QUEUE, msg);
    }

    /** 9 延迟消息:单条消息 TTL(毫秒) */
    public void sendDelay(String msg, int seconds) {
        MessagePostProcessor mpp = m -> {
            m.getMessageProperties().setExpiration(String.valueOf(seconds * 1000L));
            return m;
        };
        rabbitTemplate.convertAndSend("", DELAY_WAIT_QUEUE, msg, mpp);
        log.info("[Delay] 已发送,{} 秒后才会被消费: {}", seconds, msg);
    }

    /** 10 消费重试:消息内容包含 fail 时消费者会抛异常 */
    public void sendRetry(String msg) {
        rabbitTemplate.convertAndSend("", RETRY_QUEUE, msg);
    }

    /** 11 手动 ack:消息内容包含 bad 时消费者 nack */
    public void sendManual(String msg) {
        rabbitTemplate.convertAndSend("", MANUAL_QUEUE, msg);
    }

    /** 12 优先级:按乱序发送 1,5,10,3,7;消费者启动后会按优先级从高到低收到 */
    public void sendPriority() {
        for (int p : new int[]{1, 5, 10, 3, 7}) {
            rabbitTemplate.convertAndSend("", PRIORITY_QUEUE, "优先级=" + p, m -> {
                m.getMessageProperties().setPriority(p);
                return m;
            });
        }
    }

    /** 13 仲裁队列 */
    public void sendQuorum(String msg) {
        rabbitTemplate.convertAndSend("", QUORUM_QUEUE, msg);
    }

    /** 14 RPC:同步等待消费者返回结果,超时(reply-timeout)返回 null */
    public Object rpc(String msg) {
        return rabbitTemplate.convertSendAndReceive("", RPC_QUEUE, msg);
    }

    /** 15 幂等:同一个 messageId 发两次,消费者只处理一次 */
    public void sendIdempotent(String id) {
        MessagePostProcessor mpp = m -> {
            m.getMessageProperties().setMessageId(id);
            return m;
        };
        rabbitTemplate.convertAndSend("", IDEMPOTENT_QUEUE, "扣减库存 messageId=" + id, mpp);
        rabbitTemplate.convertAndSend("", IDEMPOTENT_QUEUE, "扣减库存 messageId=" + id, mpp);
    }

    /** 16 发布确认:三种场景观察 Confirm / Return 回调 */
    public void sendConfirm(String scenario) {
        CorrelationData cd = new CorrelationData("confirm-" + scenario);
        switch (scenario) {
            // 正常:交换机存在且路由成功 -> confirm ack=true
            case "ok" -> rabbitTemplate.convertAndSend("", SIMPLE_QUEUE, "confirm 正常", cd);
            // 交换机不存在 -> confirm ack=false(Broker 还会关闭该 channel)
            case "no-exchange" -> rabbitTemplate.convertAndSend("not.exist.exchange", "x", "confirm 无交换机", cd);
            // 交换机存在但没有匹配队列 -> Return 回调 + confirm ack=true
            case "no-route" -> rabbitTemplate.convertAndSend(DIRECT_EXCHANGE, "nobody", "confirm 无路由", cd);
            default -> throw new IllegalArgumentException("scenario 只能是 ok / no-exchange / no-route");
        }
    }
}
