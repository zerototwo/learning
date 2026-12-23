package com.example.rocketmqdemo.config;

import static com.example.rocketmqdemo.config.RocketNames.PRODUCER_GROUP;
import static com.example.rocketmqdemo.config.RocketNames.TOPICS;

import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.TransactionMQProducer;
import org.apache.rocketmq.common.topic.TopicValidator;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * RocketMQ 配置:生产者和 Topic 都用代码配置,application.yml 里只留 NameServer 地址。
 * 消费者的配置(消费组、过滤、顺序/并发、重试次数)写在各自的 @RocketMQMessageListener 注解上。
 */
@Configuration
public class RocketConfig {

    private static final Logger log = LoggerFactory.getLogger(RocketConfig.class);

    /**
     * 生产者。Bean 名必须是 defaultMQProducer:starter 自动配置的 RocketMQTemplate 按这个名字取生产者,
     * 并且自己的默认生产者会因为这里已经有 DefaultMQProducer 而不再创建。
     * 类型用 TransactionMQProducer(DefaultMQProducer 的子类),这样同一个模板既能发普通消息也能发事务消息。
     * 生产者的启动和关闭由 RocketMQTemplate 负责。
     */
    @Bean
    public DefaultMQProducer defaultMQProducer(@Value("${rocketmq.name-server}") String nameServer) {
        TransactionMQProducer producer = new TransactionMQProducer(PRODUCER_GROUP);
        producer.setNamesrvAddr(nameServer);
        producer.setSendMsgTimeout(3000);              // 单次发送超时(毫秒)
        producer.setRetryTimesWhenSendFailed(2);       // 同步发送失败后的重试次数,重试时会换一个队列/Broker
        producer.setRetryTimesWhenSendAsyncFailed(2);  // 异步发送失败后的重试次数
        return producer;
    }

    /**
     * 启动时创建 Topic(已存在则按这里的队列数更新)。
     * 注入 RocketMQTemplate 保证生产者已经启动;它又早于所有消费者容器启动,所以消费者订阅时 Topic 已经存在。
     * 不提前建的话,Broker 会在第一次发送时自动创建,但消费者要等下一次路由刷新(约 30 秒)才开始收消息。
     */
    @Bean
    public InitializingBean topicInitializer(RocketMQTemplate rocketMQTemplate) {
        return () -> TOPICS.forEach((topic, queues) -> {
            try {
                // 第一个参数是"模板 Topic",客户端借它的路由找到所有 Broker,再逐个创建。TBW102 是 Broker 自带的
                rocketMQTemplate.getProducer().createTopic(TopicValidator.AUTO_CREATE_TOPIC_KEY_TOPIC, topic, queues, null);
            } catch (MQClientException e) {
                log.warn("创建 Topic {} 失败,将依赖 Broker 自动创建: {}", topic, e.getErrorMessage());
            }
        });
    }
}
