package com.example.rabbitdemo.consumer;

import static com.example.rabbitdemo.config.RabbitNames.*;

import com.rabbitmq.client.Channel;
import java.io.IOException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/** 可靠性相关:死信 / 延迟 / 重试 / 手动 ack / 幂等 */
@Component
public class ReliabilityConsumers {

    private static final Logger log = LoggerFactory.getLogger(ReliabilityConsumers.class);

    // 7 死信队列消费者:x-death 头记录了"为什么死、从哪个队列死的、死了几次"
    @RabbitListener(queues = DLX_QUEUE)
    public void deadLetter(@Payload String body,
                           @Header(name = "x-death", required = false) Object xDeath) {
        log.warn("[死信队列] 收到死信: {} \n        x-death={}", body, xDeath);
    }

    // 9 延迟消息:消息在等待队列里等够 N 秒后才会到这里
    @RabbitListener(queues = DELAY_PROCESS_QUEUE)
    public void delayed(String msg) {
        log.info("[Delay] 延迟时间到,开始处理: {}", msg);
    }

    // 10 消费重试:自动 ack 模式下抛异常 -> 本地重试 3 次(1s,2s 间隔)-> 仍失败则 reject 且不重入队 -> 进入 DLX
    @RabbitListener(queues = RETRY_QUEUE)
    public void retry(String msg) {
        log.info("[Retry] 开始处理: {}", msg);
        if (msg.contains("fail")) {
            throw new IllegalStateException("模拟业务异常: " + msg);
        }
        log.info("[Retry] 处理成功: {}", msg);
    }

    // 11 手动 ack:业务自己决定 ack / nack / reject
    @RabbitListener(queues = MANUAL_QUEUE, containerFactory = "manualAckFactory")
    public void manual(String msg, Channel channel,
                       @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
        if (msg.contains("bad")) {
            // 参数: deliveryTag, multiple(是否批量), requeue(是否重新入队)。requeue=false -> 进入 DLX
            channel.basicNack(tag, false, false);
            log.warn("[Manual] nack 拒绝(进入死信): {}", msg);
        } else {
            channel.basicAck(tag, false);
            log.info("[Manual] ack 确认: {}", msg);
        }
    }

    // 15 幂等:MQ 保证"至少一次"投递,重复消息是常态,消费端必须自己去重。
    //    这里用内存 Set 演示;生产环境用 Redis SETNX 或数据库唯一索引。
    private final Set<String> processed = ConcurrentHashMap.newKeySet();

    @RabbitListener(queues = IDEMPOTENT_QUEUE)
    public void idempotent(@Payload String body, @Header(AmqpHeaders.MESSAGE_ID) String messageId) {
        if (!processed.add(messageId)) {
            log.warn("[幂等] 重复消息,已忽略 messageId={}", messageId);
            return;
        }
        log.info("[幂等] 首次处理: {}", body);
    }
}
