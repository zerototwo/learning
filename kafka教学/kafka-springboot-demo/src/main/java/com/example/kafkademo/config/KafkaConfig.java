package com.example.kafkademo.config;

import static com.example.kafkademo.config.KafkaNames.*;

import com.example.kafkademo.model.OrderEvent;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Kafka 配置:Topic 声明、三种 KafkaTemplate、消费者工厂、几种监听容器工厂、错误处理。
 * 生产者、消费者、监听容器全部用代码配置,application.yml 里只留连接地址。
 * 这里定义了 ProducerFactory / KafkaTemplate / ConsumerFactory / kafkaListenerContainerFactory,
 * Spring Boot 对应的自动配置会退让。
 */
@Configuration
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    // ===================== Topic 声明 =====================
    // 应用启动时 KafkaAdmin 会自动创建(已存在则跳过;已存在的 Topic 只会增加分区,不会改配置)

    @Bean
    public KafkaAdmin.NewTopics topics() {
        return new KafkaAdmin.NewTopics(
                TopicBuilder.name(SIMPLE).partitions(1).replicas(1)
                        .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(7L * 24 * 3600 * 1000)) // 消息保留 7 天,与是否被消费无关
                        .build(),
                // 分区数 = 同一消费组内最多能并行消费的消费者数
                TopicBuilder.name(KEY).partitions(3).replicas(1).build(),
                TopicBuilder.name(GROUP).partitions(3).replicas(1).build(),
                TopicBuilder.name(ORDER).partitions(3).replicas(1).build(),
                TopicBuilder.name(MANUAL).partitions(1).replicas(1).build(),
                TopicBuilder.name(BATCH).partitions(1).replicas(1).build(),
                TopicBuilder.name(RETRY).partitions(1).replicas(1).build(),
                // 死信 Topic 的分区数不能少于原 Topic(默认发到同一编号的分区)
                TopicBuilder.name(RETRY_DLT).partitions(1).replicas(1).build(),
                TopicBuilder.name(TX_A).partitions(1).replicas(1).build(),
                TopicBuilder.name(TX_B).partitions(1).replicas(1).build(),
                TopicBuilder.name(REPLAY).partitions(1).replicas(1).build(),
                // 日志压缩:后台清理线程只保留每个 key 的最新一条。为了演示效果把阈值调得很小
                TopicBuilder.name(COMPACT).partitions(1).replicas(1).compact()
                        .config(TopicConfig.SEGMENT_MS_CONFIG, "5000")
                        .config(TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, "0.01")
                        .config(TopicConfig.DELETE_RETENTION_MS_CONFIG, "1000")
                        .build(),
                // 单分区:一个分区一个 offset,最容易看清楚
                TopicBuilder.name(PULL).partitions(1).replicas(1).build());
    }

    // ===================== 生产者 =====================

    private Map<String, Object> baseProducerProps() {
        Map<String, Object> p = new HashMap<>();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        // acks=all:leader 和所有同步副本都写入才算成功,最可靠(0=不等待,1=只等 leader)
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        // 幂等生产者:网络重试时 Broker 按 (producerId, 序号) 去重,避免同一条消息写入两次
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        p.put(ProducerConfig.RETRIES_CONFIG, 3);
        // 攒批:最多等 5ms 把多条消息合并成一个批次发送,换取更高吞吐
        p.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        return p;
    }

    private Map<String, Object> stringProducerProps() {
        Map<String, Object> p = baseProducerProps();
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return p;
    }

    /** 默认的 String 生产者 */
    @Bean
    @Primary
    public ProducerFactory<String, String> producerFactory() {
        return new DefaultKafkaProducerFactory<>(stringProducerProps());
    }

    @Bean
    @Primary
    public KafkaTemplate<String, String> kafkaTemplate(ProducerFactory<String, String> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    /** 事务生产者:设置 transactionIdPrefix 后,这个工厂创建的生产者只能在事务里发送 */
    @Bean
    public ProducerFactory<String, String> txProducerFactory() {
        DefaultKafkaProducerFactory<String, String> pf = new DefaultKafkaProducerFactory<>(stringProducerProps());
        pf.setTransactionIdPrefix("demo-tx-");
        return pf;
    }

    @Bean
    public KafkaTemplate<String, String> txKafkaTemplate(
            @Qualifier("txProducerFactory") ProducerFactory<String, String> txProducerFactory) {
        return new KafkaTemplate<>(txProducerFactory);
    }

    /** JSON 对象生产者:value 用 JsonSerializer 序列化 */
    @Bean
    public ProducerFactory<String, OrderEvent> orderProducerFactory() {
        JsonSerializer<OrderEvent> json = new JsonSerializer<>();
        json.setAddTypeInfo(false); // 不在消息头里写 Java 类型,方便不同语言/项目消费
        return new DefaultKafkaProducerFactory<>(baseProducerProps(), new StringSerializer(), json);
    }

    @Bean
    public KafkaTemplate<String, OrderEvent> orderKafkaTemplate(ProducerFactory<String, OrderEvent> orderProducerFactory) {
        return new KafkaTemplate<>(orderProducerFactory);
    }

    // ===================== 消费者 =====================

    private Map<String, Object> baseConsumerProps() {
        Map<String, Object> p = new HashMap<>();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        // 新消费组第一次启动、没有已提交的偏移量时从哪里开始读:
        // earliest = 从最早的消息开始;latest(Kafka 默认) = 只读启动之后的新消息
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // 关闭客户端的定时自动提交,偏移量由 Spring 容器按 AckMode 提交
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        return p;
    }

    /** 默认的 String 消费者工厂。消费组不在这里配,每个 @KafkaListener 用 groupId 自己指定 */
    @Bean
    public ConsumerFactory<String, String> consumerFactory() {
        return new DefaultKafkaConsumerFactory<>(baseConsumerProps(), new StringDeserializer(), new StringDeserializer());
    }

    // ===================== 监听容器工厂 =====================

    /** String 消息的容器工厂公共部分:消费者工厂 + 重试/死信错误处理器,各 Bean 再按需调整 */
    private ConcurrentKafkaListenerContainerFactory<String, String> stringFactory(
            ConsumerFactory<String, String> consumerFactory, DefaultErrorHandler errorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }

    /** 默认工厂:Bean 名必须是 kafkaListenerContainerFactory,@KafkaListener 不指定 containerFactory 时用它 */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory, DefaultErrorHandler errorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory = stringFactory(consumerFactory, errorHandler);
        // BATCH(也是默认值):每轮 poll 拉到的消息全部处理完后,统一提交一次偏移量
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.BATCH);
        return factory;
    }

    /** 手动提交偏移量:监听方法里通过 Acknowledgment 决定何时提交 */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> manualAckFactory(
            ConsumerFactory<String, String> consumerFactory, DefaultErrorHandler errorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory = stringFactory(consumerFactory, errorHandler);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    /** 批量消费:监听方法参数可以是 List,一次处理一批 */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> batchFactory(
            ConsumerFactory<String, String> consumerFactory, DefaultErrorHandler errorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory = stringFactory(consumerFactory, errorHandler);
        factory.setBatchListener(true);
        return factory;
    }

    /** JSON 对象消费者:value 用 JsonDeserializer 反序列化成 OrderEvent */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderEvent> orderListenerFactory() {
        // ErrorHandlingDeserializer 包一层:遇到无法解析的"毒药消息"时不会让消费者卡死在这条消息上
        ErrorHandlingDeserializer<OrderEvent> value =
                new ErrorHandlingDeserializer<>(new JsonDeserializer<>(OrderEvent.class, false));
        ConcurrentKafkaListenerContainerFactory<String, OrderEvent> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(baseConsumerProps(), new StringDeserializer(), value));
        return factory;
    }

    // ===================== 错误处理:重试 + 死信 =====================

    /**
     * 由上面的 stringFactory 设置到默认、手动提交、批量三个容器工厂。
     * 消费抛异常 -> 每隔 1 秒重试,共重试 2 次(含第一次共 3 次)-> 仍失败则发送到 "原Topic.DLT"。
     * 注意:这是阻塞重试,重试期间该分区后面的消息都在等待。
     */
    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<String, String> kafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate);
        return new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 2L));
    }
}
