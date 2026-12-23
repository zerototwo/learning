package com.example.rabbitdemo.config;

import static com.example.rabbitdemo.config.RabbitNames.*;

import java.util.Map;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.HeadersExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 交换机 / 队列 / 绑定的声明。应用启动时 RabbitAdmin 会自动在 Broker 上创建(已存在则跳过)。
 * Topic 交换机的队列在 TopicConsumers 里用注解声明,作为另一种写法的对比。
 */
@Configuration
public class TopologyConfig {

    /** 1 简单模式 + 2 工作队列:使用默认交换机,routingKey = 队列名 */
    @Bean
    public Declarables simpleAndWork() {
        return new Declarables(new Queue(SIMPLE_QUEUE, true), new Queue(WORK_QUEUE, true));
    }

    /** 3 Fanout:广播,忽略 routingKey,所有绑定队列都收到 */
    @Bean
    public Declarables fanout() {
        FanoutExchange ex = new FanoutExchange(FANOUT_EXCHANGE);
        Queue email = new Queue(FANOUT_EMAIL_QUEUE);
        Queue sms = new Queue(FANOUT_SMS_QUEUE);
        return new Declarables(ex, email, sms,
                BindingBuilder.bind(email).to(ex),
                BindingBuilder.bind(sms).to(ex));
    }

    /** 4 Direct:routingKey 完全匹配;一个队列可以绑定多个 key */
    @Bean
    public Declarables direct() {
        DirectExchange ex = new DirectExchange(DIRECT_EXCHANGE);
        Queue info = new Queue(DIRECT_INFO_QUEUE);
        Queue error = new Queue(DIRECT_ERROR_QUEUE);
        return new Declarables(ex, info, error,
                BindingBuilder.bind(info).to(ex).with("info"),
                BindingBuilder.bind(info).to(ex).with("warning"),
                BindingBuilder.bind(error).to(ex).with("error"));
    }

    /** 6 Headers:按消息头匹配,不看 routingKey。whereAll = 所有头都要匹配(whereAny = 任意一个) */
    @Bean
    public Declarables headers() {
        HeadersExchange ex = new HeadersExchange(HEADERS_EXCHANGE);
        Queue q = new Queue(HEADERS_QUEUE);
        Binding b = BindingBuilder.bind(q).to(ex).whereAll(Map.<String, Object>of("type", "vip", "level", "gold")).match();
        return new Declarables(ex, q, b);
    }

    /** 7 死信交换机 + 死信队列:所有"死掉"的消息最终汇集到这里 */
    @Bean
    public Declarables deadLetter() {
        DirectExchange ex = new DirectExchange(DLX_EXCHANGE);
        Queue q = new Queue(DLX_QUEUE);
        return new Declarables(ex, q, BindingBuilder.bind(q).to(ex).with(DLX_KEY));
    }

    /**
     * 8 TTL + 最大长度。消息变成死信的三种原因都能在这里演示:
     * 过期(ttl)、队列满被挤出(maxLength)、消费者 nack/reject 且不重入队(见 retry/manual 队列)
     */
    @Bean
    public Queue ttlQueue() {
        return QueueBuilder.durable(TTL_QUEUE)
                .ttl(10_000)                      // 队列级 TTL:10 秒没人消费就过期
                .maxLength(5)                     // 最多 5 条,超出时最老的消息成为死信
                .deadLetterExchange(DLX_EXCHANGE)
                .deadLetterRoutingKey(DLX_KEY)
                .build();
    }

    /**
     * 9 延迟消息:消息先进入"等待队列"(无消费者),单条消息设置 expiration,
     * 过期后被死信到处理交换机,再路由到真正的处理队列 -> 达到"延迟 N 秒再消费"的效果。
     */
    @Bean
    public Declarables delay() {
        Queue wait = QueueBuilder.durable(DELAY_WAIT_QUEUE)
                .deadLetterExchange(DELAY_PROCESS_EXCHANGE)
                .deadLetterRoutingKey(DELAY_PROCESS_KEY)
                .build();
        DirectExchange ex = new DirectExchange(DELAY_PROCESS_EXCHANGE);
        Queue process = new Queue(DELAY_PROCESS_QUEUE);
        return new Declarables(wait, ex, process, BindingBuilder.bind(process).to(ex).with(DELAY_PROCESS_KEY));
    }

    /** 10/11 重试队列 & 手动 ack 队列:失败的消息都进入 DLX */
    @Bean
    public Declarables failureHandling() {
        return new Declarables(
                QueueBuilder.durable(RETRY_QUEUE).deadLetterExchange(DLX_EXCHANGE).deadLetterRoutingKey(DLX_KEY).build(),
                QueueBuilder.durable(MANUAL_QUEUE).deadLetterExchange(DLX_EXCHANGE).deadLetterRoutingKey(DLX_KEY).build());
    }

    /** 12 优先级队列:x-max-priority 越大越先被消费(范围建议 1~10) */
    @Bean
    public Queue priorityQueue() {
        return QueueBuilder.durable(PRIORITY_QUEUE).maxPriority(10).build();
    }

    /** 13 仲裁队列(Quorum):基于 Raft 的高可用队列,生产环境推荐替代经典镜像队列 */
    @Bean
    public Queue quorumQueue() {
        return QueueBuilder.durable(QUORUM_QUEUE).quorum().build();
    }

    /** 14 RPC & 15 幂等 */
    @Bean
    public Declarables rpcAndIdempotent() {
        return new Declarables(new Queue(RPC_QUEUE), new Queue(IDEMPOTENT_QUEUE));
    }
}
