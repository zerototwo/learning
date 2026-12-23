package com.example.rabbitdemo.consumer;

import static com.example.rabbitdemo.config.RabbitNames.TOPIC_EXCHANGE;

import com.example.rabbitdemo.model.OrderMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.ExchangeTypes;
import org.springframework.amqp.rabbit.annotation.Exchange;
import org.springframework.amqp.rabbit.annotation.Queue;
import org.springframework.amqp.rabbit.annotation.QueueBinding;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * 5 Topic 模式 —— 这里演示"注解声明"写法:队列、交换机、绑定都在 @RabbitListener 里一次声明。
 * 通配符:* 匹配恰好一个单词;# 匹配零个或多个单词(单词以 . 分隔)。
 *
 * 发 order.create -> order队列 + all队列
 * 发 order.pay    -> order队列 + pay队列 + all队列
 * 发 user.register-> 仅 all队列
 */
@Component
public class TopicConsumers {

    private static final Logger log = LoggerFactory.getLogger(TopicConsumers.class);

    @RabbitListener(bindings = @QueueBinding(
            value = @Queue(name = "demo.topic.order.queue", durable = "true"),
            exchange = @Exchange(name = TOPIC_EXCHANGE, type = ExchangeTypes.TOPIC),
            key = "order.*"))
    public void order(OrderMessage msg) {
        log.info("[Topic-order.*] {}", msg);
    }

    @RabbitListener(bindings = @QueueBinding(
            value = @Queue(name = "demo.topic.pay.queue", durable = "true"),
            exchange = @Exchange(name = TOPIC_EXCHANGE, type = ExchangeTypes.TOPIC),
            key = "*.pay"))
    public void pay(OrderMessage msg) {
        log.info("[Topic-*.pay] {}", msg);
    }

    @RabbitListener(bindings = @QueueBinding(
            value = @Queue(name = "demo.topic.all.queue", durable = "true"),
            exchange = @Exchange(name = TOPIC_EXCHANGE, type = ExchangeTypes.TOPIC),
            key = "#"))
    public void all(OrderMessage msg) {
        log.info("[Topic-#] {}", msg);
    }
}
