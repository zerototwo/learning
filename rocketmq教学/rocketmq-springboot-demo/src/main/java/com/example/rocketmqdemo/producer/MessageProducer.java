package com.example.rocketmqdemo.producer;

import static com.example.rocketmqdemo.config.RocketNames.*;

import com.example.rocketmqdemo.model.OrderEvent;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.apache.rocketmq.spring.support.RocketMQHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

/** 所有发送逻辑集中在这里,Controller 只负责接收请求。destination 的格式是 "Topic" 或 "Topic:Tag" */
@Service
public class MessageProducer {

    private static final Logger log = LoggerFactory.getLogger(MessageProducer.class);

    private final RocketMQTemplate template;

    public MessageProducer(RocketMQTemplate template) {
        this.template = template;
    }

    /** 1 同步发送:阻塞等 Broker 返回结果,最可靠,最常用 */
    public Map<String, Object> sendSync(String msg) {
        return describe(template.syncSend(SIMPLE, msg));
    }

    /** 2 异步发送:立刻返回,结果在回调里处理,适合对响应时间敏感的链路 */
    public void sendAsync(String msg) {
        template.asyncSend(SIMPLE, msg, new SendCallback() {
            @Override
            public void onSuccess(SendResult result) {
                log.info("[异步发送成功] msgId={} queue={}", result.getMsgId(), result.getMessageQueue().getQueueId());
            }

            @Override
            public void onException(Throwable e) {
                log.error("[异步发送失败] {}", msg, e);
            }
        });
    }

    /** 3 单向发送:只管发,不等任何结果,最快但可能丢,适合日志这类允许丢失的场景 */
    public void sendOneWay(String msg) {
        template.sendOneWay(SIMPLE, msg);
    }

    /** 4 批量发送:多条消息打包成一次网络请求,消费者收到的仍是一条条独立的消息 */
    public Map<String, Object> sendBatch(int count) {
        List<Message<String>> messages = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            messages.add(MessageBuilder.withPayload("批量消息-" + i).build());
        }
        return describe(template.syncSend(SIMPLE, messages));
    }

    /** 5 Tag 过滤:Tag 是 Topic 下的二级分类,消费者按 Tag 订阅,过滤在 Broker 端完成 */
    public void sendTag(String tag, String msg) {
        template.syncSend(FILTER_TAG + ":" + tag, msg);
    }

    /** 6 SQL92 过滤:自定义消息头会变成消息的"用户属性",消费者用 SQL 表达式按属性过滤 */
    public void sendSql(int amount, String region) {
        template.syncSend(FILTER_SQL, MessageBuilder.withPayload("订单 amount=" + amount + " region=" + region)
                .setHeader("amount", amount)
                .setHeader("region", region)
                .build());
    }

    /**
     * 7 顺序消息:hashKey 相同的消息进同一个队列,队列内先进先出。
     * 3 个订单交叉发送 4 个步骤,每个订单自己的步骤严格有序。
     */
    public void sendOrderly() {
        for (String step : new String[]{"1创建", "2支付", "3发货", "4完成"}) {
            for (String order : new String[]{"order-A", "order-B", "order-C"}) {
                template.syncSendOrderly(ORDERLY, order + " " + step, order);
            }
        }
    }

    /** 8 延迟消息(任意时长):RocketMQ 5.x 的定时消息,精确到秒 */
    public void sendDelay(String msg, long seconds) {
        template.syncSendDelayTimeSeconds(DELAY, msg, seconds);
    }

    /** 8 延迟消息(延迟级别):4.x 的做法,只能选 18 个固定级别:1s 5s 10s 30s 1m 2m 3m 4m 5m 6m 7m 8m 9m 10m 20m 30m 1h 2h */
    public void sendDelayLevel(String msg, int level) {
        template.syncSend(DELAY, MessageBuilder.withPayload(msg).build(), 3000, level);
    }

    /**
     * 9 事务消息:先发"半消息"(消费者不可见),再执行本地事务,由 OrderTransactionListener 的返回值决定提交还是回滚。
     * action 透传给本地事务:commit / rollback / unknown(模拟结果未知,等 Broker 回查)。
     */
    public String sendTx(String action) {
        String txKey = UUID.randomUUID().toString().substring(0, 8);
        Message<String> message = MessageBuilder.withPayload("订单已支付 " + txKey)
                .setHeader(RocketMQHeaders.KEYS, txKey)
                .build();
        return txKey + " -> " + template.sendMessageInTransaction(TX, message, action).getLocalTransactionState();
    }

    /** 10 集群消费:同组两个消费者分摊,每条消息只被其中一个处理 */
    public void sendCluster(int count) {
        for (int i = 1; i <= count; i++) {
            template.syncSend(CLUSTER, "集群消息-" + i);
        }
    }

    /** 10 广播消费:同组每个消费者都收到一份 */
    public void sendBroadcast(String msg) {
        template.syncSend(BROADCAST, msg);
    }

    /** 11 消费重试:内容包含 fail 时消费者抛异常 */
    public void sendRetry(String msg) {
        template.syncSend(RETRY, msg);
    }

    /** 12 请求-应答:同步等待消费者的返回值,超时抛异常 */
    public String rpc(String msg) {
        return template.sendAndReceive(RPC, msg, String.class, 5000);
    }

    /** 13 JSON 对象 + 消息 Key:Key 是业务标识(订单号),可以用它在 Broker 上查消息,也常用来做幂等 */
    public OrderEvent sendOrder() {
        OrderEvent order = new OrderEvent(UUID.randomUUID().toString().substring(0, 8),
                "user-1001", new BigDecimal("99.90"), "CREATED");
        template.syncSend(ORDER + ":created", MessageBuilder.withPayload(order)
                .setHeader(RocketMQHeaders.KEYS, order.orderId())
                .build());
        return order;
    }

    /** 14 拉模式:往单队列 Topic 发 count 条,返回最后一条的发送结果(queueOffset 就是它在队列里的位置) */
    public Map<String, Object> sendPull(int count) {
        SendResult last = null;
        for (int i = 1; i <= Math.max(count, 1); i++) {
            last = template.syncSend(PULL, "拉取消息-" + i);
        }
        return describe(last);
    }

    private static Map<String, Object> describe(SendResult result) {
        return Map.of("status", result.getSendStatus().name(),
                "msgId", result.getMsgId(),
                "queueId", result.getMessageQueue().getQueueId(),
                "queueOffset", result.getQueueOffset());
    }
}
