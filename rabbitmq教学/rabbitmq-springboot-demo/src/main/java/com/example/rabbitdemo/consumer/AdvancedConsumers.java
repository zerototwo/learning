package com.example.rabbitdemo.consumer;

import static com.example.rabbitdemo.config.RabbitNames.*;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/** 进阶特性:优先级 / 仲裁队列 / RPC */
@Component
public class AdvancedConsumers {

    private static final Logger log = LoggerFactory.getLogger(AdvancedConsumers.class);

    // 12 优先级:autoStartup=false,先让消息堆积,再通过接口手动启动,才能看到"高优先级先出"
    @RabbitListener(id = PRIORITY_LISTENER_ID, queues = PRIORITY_QUEUE, autoStartup = "false")
    public void priority(String msg) {
        log.info("[Priority] 收到: {}", msg);
    }

    // 13 仲裁队列:使用上与普通队列完全一致,区别在于 Broker 端的复制与持久化策略
    @RabbitListener(queues = QUORUM_QUEUE)
    public void quorum(String msg) {
        log.info("[Quorum] 收到: {}", msg);
    }

    // 14 RPC 服务端:方法的返回值会自动发送到请求消息的 replyTo 队列,并带上 correlationId
    @RabbitListener(queues = RPC_QUEUE)
    public String rpc(String msg) {
        log.info("[RPC-服务端] 收到请求: {}", msg);
        return "已处理: " + msg.toUpperCase();
    }
}
