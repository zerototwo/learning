package com.example.rocketmqdemo.pull;

import static com.example.rocketmqdemo.config.RocketNames.PULL;
import static com.example.rocketmqdemo.config.RocketNames.PULL_LITE_GROUP;

import java.util.List;
import org.apache.rocketmq.client.consumer.DefaultLitePullConsumer;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageQueue;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 14 拉模式(推荐 API):assign 指定队列,seek 定位到自己保存的 offset,之后 poll 取消息。
 * 用法和 Kafka 的 consumer 几乎一样,拉取位置由客户端内部往后推,不用每次传 offset。
 */
@Component
public class LitePullWorker extends AbstractPullWorker {

    public LitePullWorker(@Value("${rocketmq.name-server}") String nameServer, OffsetStore offsetStore) {
        super(PULL_LITE_GROUP, nameServer, offsetStore);
    }

    @Override
    protected void pullLoop() throws Exception {
        DefaultLitePullConsumer consumer = new DefaultLitePullConsumer(group);
        consumer.setNamesrvAddr(nameServer);
        consumer.setAutoCommit(false); // 进度自己存,不提交给 Broker
        consumer.setPullBatchSize(BATCH_SIZE);
        consumer.start();
        try {
            MessageQueue queue = consumer.fetchMessageQueues(PULL).iterator().next();
            consumer.assign(List.of(queue));
            long offset = savedOffset();
            try {
                consumer.seek(queue, offset);
            } catch (MQClientException e) {
                // seek 会校验范围,越界直接抛异常,由你决定从哪里重新开始
                log.error("[{}] 保存的 offset={} 不在队列范围内,未启动。用 reset 接口改正后再启动: {}",
                        group, offset, e.getErrorMessage());
                return;
            }
            log.info("[{}] 开始拉取 {} 起始 offset={}", group, queue, offset);
            while (keepRunning()) {
                List<MessageExt> messages = consumer.poll(1000);
                if (messages.isEmpty()) {
                    continue;
                }
                messages.forEach(this::handle);
                // 下一个位置 = 最后一条的 offset + 1;同样是先处理、后保存
                saveOffset(messages.get(messages.size() - 1).getQueueOffset() + 1);
            }
        } finally {
            consumer.shutdown();
        }
    }
}
