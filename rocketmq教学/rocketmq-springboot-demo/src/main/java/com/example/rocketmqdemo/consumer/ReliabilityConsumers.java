package com.example.rocketmqdemo.consumer;

import static com.example.rocketmqdemo.config.RocketNames.*;

import java.nio.charset.StandardCharsets;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.annotation.RocketMQTransactionListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.apache.rocketmq.spring.core.RocketMQLocalTransactionListener;
import org.apache.rocketmq.spring.core.RocketMQLocalTransactionState;
import org.apache.rocketmq.spring.core.RocketMQReplyListener;
import org.apache.rocketmq.spring.support.RocketMQHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Component;

/** 可靠性与进阶:事务消息 / 消费重试与死信 / 请求-应答 */
public class ReliabilityConsumers {

    private static final Logger log = LoggerFactory.getLogger(ReliabilityConsumers.class);

    /**
     * 9 事务消息的本地事务监听器(生产者一侧的逻辑,一个 RocketMQTemplate 只能有一个)。
     * 流程:发半消息 -> executeLocalTransaction 执行本地事务 -> 按返回值提交或回滚;
     * 返回 UNKNOWN 或者一直没有回应时,Broker 会定时调用 checkLocalTransaction 来"回查"结果。
     */
    @RocketMQTransactionListener
    public static class OrderTransactionListener implements RocketMQLocalTransactionListener {

        @Override
        public RocketMQLocalTransactionState executeLocalTransaction(Message msg, Object arg) {
            // 真实业务里在这里写数据库(比如把订单改为已支付),成功返回 COMMIT,失败返回 ROLLBACK
            String action = String.valueOf(arg);
            log.info("[事务-执行本地事务] key={} 结果={}", key(msg), action);
            return switch (action) {
                case "commit" -> RocketMQLocalTransactionState.COMMIT;      // 半消息变为正式消息,消费者可见
                case "rollback" -> RocketMQLocalTransactionState.ROLLBACK;  // 半消息被丢弃,消费者永远收不到
                default -> RocketMQLocalTransactionState.UNKNOWN;           // 结果未知,等 Broker 回查
            };
        }

        @Override
        public RocketMQLocalTransactionState checkLocalTransaction(Message msg) {
            // 真实业务里在这里查数据库,确认本地事务到底成功了没有。这里模拟"查到已经成功"
            log.info("[事务-Broker 回查] key={} -> 查到本地事务已成功,提交", key(msg));
            return RocketMQLocalTransactionState.COMMIT;
        }

        private static Object key(Message<?> msg) {
            return msg.getHeaders().get(RocketMQHeaders.PREFIX + RocketMQHeaders.KEYS);
        }
    }

    // 9 事务消息的消费者:只有提交了的消息才会到这里
    @Component
    @RocketMQMessageListener(topic = TX, consumerGroup = "demo-tx-group")
    public static class TxConsumer implements RocketMQListener<String> {
        @Override
        public void onMessage(String msg) {
            log.info("[事务-消费者] 收到已提交的消息: {}", msg);
        }
    }

    /**
     * 11 消费重试:监听方法抛异常 = 消费失败,消息被发回 Broker,过一段时间重新投递。
     * maxReconsumeTimes = 2            最多重试 2 次(加上第一次共处理 3 次),之后进入死信队列
     * delayLevelWhenNextConsume = 2    每次重试间隔用延迟级别 2(5 秒);默认 0 表示由 Broker 控制,间隔逐次拉长(10s 30s 1m ...)
     */
    @Component
    @RocketMQMessageListener(topic = RETRY, consumerGroup = RETRY_GROUP, maxReconsumeTimes = 2, delayLevelWhenNextConsume = 2)
    public static class RetryConsumer implements RocketMQListener<MessageExt> {
        @Override
        public void onMessage(MessageExt m) {
            String body = new String(m.getBody(), StandardCharsets.UTF_8);
            log.info("[Retry] 第 {} 次处理 msgId={} body={}", m.getReconsumeTimes() + 1, m.getMsgId(), body);
            if (body.contains("fail")) {
                throw new IllegalStateException("模拟业务异常: " + body);
            }
            log.info("[Retry] 处理成功: {}", body);
        }
    }

    // 11 死信队列:重试耗尽的消息进入 "%DLQ%消费组名" 这个 Topic,需要单独订阅来处理(告警、人工介入)
    @Component
    @RocketMQMessageListener(topic = RETRY_DLQ, consumerGroup = "demo-dlq-group")
    public static class DlqConsumer implements RocketMQListener<MessageExt> {
        @Override
        public void onMessage(MessageExt m) {
            log.warn("[死信] msgId={} 已重试 {} 次 body={}", m.getMsgId(), m.getReconsumeTimes(),
                    new String(m.getBody(), StandardCharsets.UTF_8));
        }
    }

    // 12 请求-应答的服务端:实现 RocketMQReplyListener,返回值会自动回给发送方
    @Component
    @RocketMQMessageListener(topic = RPC, consumerGroup = "demo-rpc-group")
    public static class RpcConsumer implements RocketMQReplyListener<String, String> {
        @Override
        public String onMessage(String msg) {
            log.info("[RPC-服务端] 收到请求: {}", msg);
            return "已处理: " + msg.toUpperCase();
        }
    }
}
