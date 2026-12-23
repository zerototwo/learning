package com.example.rocketmqdemo.pull;

import static com.example.rocketmqdemo.config.RocketNames.PULL;
import static com.example.rocketmqdemo.config.RocketNames.PULL_RAW_GROUP;

import org.apache.rocketmq.client.consumer.DefaultMQPullConsumer;
import org.apache.rocketmq.client.consumer.PullResult;
import org.apache.rocketmq.common.message.MessageQueue;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 14 拉模式(原始 API):每次拉取都要自己传 offset,拉完自己算下一个 offset、自己保存。
 * DefaultMQPullConsumer 已标记过时,但很多老项目还在用,这里按正确的姿势写一遍。
 */
@Component
@SuppressWarnings("deprecation")
public class RawPullWorker extends AbstractPullWorker {

    public RawPullWorker(@Value("${rocketmq.name-server}") String nameServer, OffsetStore offsetStore) {
        super(PULL_RAW_GROUP, nameServer, offsetStore);
    }

    @Override
    protected void pullLoop() throws Exception {
        DefaultMQPullConsumer consumer = new DefaultMQPullConsumer(group);
        consumer.setNamesrvAddr(nameServer);
        consumer.start();
        try {
            // 没有重平衡,拉哪个队列自己定。示例 Topic 只有 1 个队列
            MessageQueue queue = consumer.fetchSubscribeMessageQueues(PULL).iterator().next();
            long offset = savedOffset();
            log.info("[{}] 开始拉取 {} 起始 offset={}", group, queue, offset);
            while (keepRunning()) {
                // 长轮询:没有新消息时请求挂在 Broker 上(最多 20 秒),一有消息立刻返回
                PullResult result = consumer.pullBlockIfNotFound(queue, "*", offset, BATCH_SIZE);
                switch (result.getPullStatus()) {
                    case FOUND -> result.getMsgFoundList().forEach(this::handle);
                    // 传的 offset 不在队列范围内(消息已过期删除,或 Broker 数据被重建),Broker 会给出纠正后的位置
                    case OFFSET_ILLEGAL -> log.warn("[{}] offset={} 不在队列范围 [{}, {}] 内,按 Broker 的纠正从 {} 继续",
                            group, offset, result.getMinOffset(), result.getMaxOffset(), result.getNextBeginOffset());
                    default -> { } // NO_NEW_MSG / NO_MATCHED_MSG:这一轮没有要处理的
                }
                // 下一个位置以 Broker 返回的为准,不要自己用 offset + 条数 去算
                if (result.getNextBeginOffset() != offset) {
                    offset = result.getNextBeginOffset();
                    saveOffset(offset); // 先处理、后保存:中途崩溃最多重复处理这一批,不会丢
                }
            }
        } finally {
            consumer.shutdown();
        }
    }
}
