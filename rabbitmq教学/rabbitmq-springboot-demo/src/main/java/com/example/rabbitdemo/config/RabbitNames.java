package com.example.rabbitdemo.config;

/** 所有交换机 / 队列 / 路由键名称集中管理 */
public final class RabbitNames {
    private RabbitNames() {}

    // 1. 简单模式 & 2. 工作队列
    public static final String SIMPLE_QUEUE = "demo.simple.queue";
    public static final String WORK_QUEUE = "demo.work.queue";

    // 3. 发布订阅 Fanout
    public static final String FANOUT_EXCHANGE = "demo.fanout.exchange";
    public static final String FANOUT_EMAIL_QUEUE = "demo.fanout.email.queue";
    public static final String FANOUT_SMS_QUEUE = "demo.fanout.sms.queue";

    // 4. 路由模式 Direct
    public static final String DIRECT_EXCHANGE = "demo.direct.exchange";
    public static final String DIRECT_INFO_QUEUE = "demo.direct.info.queue";
    public static final String DIRECT_ERROR_QUEUE = "demo.direct.error.queue";

    // 5. 主题模式 Topic(队列用注解声明,见 TopicConsumers)
    public static final String TOPIC_EXCHANGE = "demo.topic.exchange";

    // 6. Headers 交换机
    public static final String HEADERS_EXCHANGE = "demo.headers.exchange";
    public static final String HEADERS_QUEUE = "demo.headers.queue";

    // 7. 死信交换机 DLX
    public static final String DLX_EXCHANGE = "demo.dlx.exchange";
    public static final String DLX_QUEUE = "demo.dlx.queue";
    public static final String DLX_KEY = "dlx";

    // 8. TTL + 最大长度(无消费者,过期/溢出进入死信)
    public static final String TTL_QUEUE = "demo.ttl.queue";

    // 9. 延迟消息(TTL + DLX 实现)
    public static final String DELAY_WAIT_QUEUE = "demo.delay.wait.queue";
    public static final String DELAY_PROCESS_EXCHANGE = "demo.delay.process.exchange";
    public static final String DELAY_PROCESS_QUEUE = "demo.delay.process.queue";
    public static final String DELAY_PROCESS_KEY = "process";

    // 10. 消费重试 & 11. 手动 ack
    public static final String RETRY_QUEUE = "demo.retry.queue";
    public static final String MANUAL_QUEUE = "demo.manual.queue";

    // 12. 优先级队列
    public static final String PRIORITY_QUEUE = "demo.priority.queue";
    public static final String PRIORITY_LISTENER_ID = "priorityListener";

    // 13. 仲裁队列
    public static final String QUORUM_QUEUE = "demo.quorum.queue";

    // 14. RPC
    public static final String RPC_QUEUE = "demo.rpc.queue";

    // 15. 幂等消费
    public static final String IDEMPOTENT_QUEUE = "demo.idempotent.queue";
}
