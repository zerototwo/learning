package com.example.rocketmqdemo.consumer;

import static com.example.rocketmqdemo.config.RocketNames.*;

import com.example.rocketmqdemo.model.OrderEvent;
import java.nio.charset.StandardCharsets;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.spring.annotation.ConsumeMode;
import org.apache.rocketmq.spring.annotation.MessageModel;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.annotation.SelectorType;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * 基础消费者。RocketMQ 的规则:一个监听类 = 一个消费者,所以每个知识点是一个静态内部类。
 * 泛型决定收到什么:String / 业务对象(JSON 自动转换)/ MessageExt(原始消息,带队列、偏移量、重试次数等信息)。
 * 注意"订阅关系一致":同一个消费组里的所有消费者,订阅的 Topic 和 Tag 必须完全一样,所以不同的订阅要用不同的组。
 */
public class BasicConsumers {

    private static final Logger log = LoggerFactory.getLogger(BasicConsumers.class);

    private static String body(MessageExt m) {
        return new String(m.getBody(), StandardCharsets.UTF_8);
    }

    // 1-4 同步 / 异步 / 单向 / 批量发送的消息都到这里
    @Component
    @RocketMQMessageListener(topic = SIMPLE, consumerGroup = "demo-simple-group")
    public static class SimpleConsumer implements RocketMQListener<MessageExt> {
        @Override
        public void onMessage(MessageExt m) {
            log.info("[Simple] msgId={} queue={} offset={} body={}", m.getMsgId(), m.getQueueId(), m.getQueueOffset(), body(m));
        }
    }

    // 5 Tag 过滤:只收 create 和 pay,多个 Tag 用 || 连接,* 表示全部
    @Component
    @RocketMQMessageListener(topic = FILTER_TAG, consumerGroup = "demo-tag-order-group", selectorExpression = "create || pay")
    public static class TagOrderConsumer implements RocketMQListener<MessageExt> {
        @Override
        public void onMessage(MessageExt m) {
            log.info("[Tag-订单服务(create||pay)] tag={} body={}", m.getTags(), body(m));
        }
    }

    // 5 Tag 过滤:只收 refund
    @Component
    @RocketMQMessageListener(topic = FILTER_TAG, consumerGroup = "demo-tag-refund-group", selectorExpression = "refund")
    public static class TagRefundConsumer implements RocketMQListener<MessageExt> {
        @Override
        public void onMessage(MessageExt m) {
            log.info("[Tag-退款服务(refund)] tag={} body={}", m.getTags(), body(m));
        }
    }

    // 6 SQL92 过滤:按消息属性做条件判断,需要 Broker 开启 enablePropertyFilter=true
    @Component
    @RocketMQMessageListener(topic = FILTER_SQL, consumerGroup = "demo-sql-group",
            selectorType = SelectorType.SQL92, selectorExpression = "amount > 100 AND region = 'east'")
    public static class SqlConsumer implements RocketMQListener<MessageExt> {
        @Override
        public void onMessage(MessageExt m) {
            log.info("[SQL(amount>100 且 region=east)] amount={} region={} body={}",
                    m.getUserProperty("amount"), m.getUserProperty("region"), body(m));
        }
    }

    // 7 顺序消息:ORDERLY 表示同一个队列同一时刻只有一个线程在消费,保证队列内顺序。
    //   默认的 CONCURRENTLY(并发消费)会用多个线程同时处理一个队列,顺序就乱了。
    @Component
    @RocketMQMessageListener(topic = ORDERLY, consumerGroup = "demo-orderly-group", consumeMode = ConsumeMode.ORDERLY)
    public static class OrderlyConsumer implements RocketMQListener<MessageExt> {
        @Override
        public void onMessage(MessageExt m) {
            log.info("[Orderly] queue={} thread={} body={}", m.getQueueId(), Thread.currentThread().getName(), body(m));
        }
    }

    // 8 延迟消息:用"现在 - 消息产生时间"算出实际延迟了多久
    @Component
    @RocketMQMessageListener(topic = DELAY, consumerGroup = "demo-delay-group")
    public static class DelayConsumer implements RocketMQListener<MessageExt> {
        @Override
        public void onMessage(MessageExt m) {
            log.info("[Delay] 实际延迟 {} 秒 body={}", (System.currentTimeMillis() - m.getBornTimestamp()) / 1000, body(m));
        }
    }

    // 10 集群消费(默认模式):同组的两个消费者分摊队列,每条消息只被其中一个处理。
    //    两个消费者在同一个进程里属于同一个组时,必须用 instanceName 区分,相当于模拟两个应用实例。
    @Component
    @RocketMQMessageListener(topic = CLUSTER, consumerGroup = "demo-cluster-group", instanceName = "cluster-a")
    public static class ClusterConsumerA implements RocketMQListener<MessageExt> {
        @Override
        public void onMessage(MessageExt m) {
            log.info("[集群-实例A] queue={} body={}", m.getQueueId(), body(m));
        }
    }

    @Component
    @RocketMQMessageListener(topic = CLUSTER, consumerGroup = "demo-cluster-group", instanceName = "cluster-b")
    public static class ClusterConsumerB implements RocketMQListener<MessageExt> {
        @Override
        public void onMessage(MessageExt m) {
            log.info("[集群-实例B] queue={} body={}", m.getQueueId(), body(m));
        }
    }

    // 10 广播消费:同组的每个消费者都收到全部消息。广播模式下消费失败不会重试,进度保存在消费者本地。
    @Component
    @RocketMQMessageListener(topic = BROADCAST, consumerGroup = "demo-broadcast-group",
            messageModel = MessageModel.BROADCASTING, instanceName = "broadcast-a")
    public static class BroadcastConsumerA implements RocketMQListener<String> {
        @Override
        public void onMessage(String msg) {
            log.info("[广播-实例A] {}", msg);
        }
    }

    @Component
    @RocketMQMessageListener(topic = BROADCAST, consumerGroup = "demo-broadcast-group",
            messageModel = MessageModel.BROADCASTING, instanceName = "broadcast-b")
    public static class BroadcastConsumerB implements RocketMQListener<String> {
        @Override
        public void onMessage(String msg) {
            log.info("[广播-实例B] {}", msg);
        }
    }

    // 13 JSON 对象:泛型写业务类型,消息体自动从 JSON 转成对象
    @Component
    @RocketMQMessageListener(topic = ORDER, consumerGroup = "demo-order-group")
    public static class OrderConsumer implements RocketMQListener<OrderEvent> {
        @Override
        public void onMessage(OrderEvent order) {
            log.info("[Order] {}", order);
        }
    }
}
