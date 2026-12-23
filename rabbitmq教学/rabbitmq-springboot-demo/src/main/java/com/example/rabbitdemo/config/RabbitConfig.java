package com.example.rabbitdemo.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.boot.autoconfigure.amqp.RabbitTemplateCustomizer;
import org.springframework.boot.autoconfigure.amqp.SimpleRabbitListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** 通用配置:JSON 序列化、发布确认/返回回调、手动 ack 的监听容器工厂 */
@Configuration
public class RabbitConfig {

    private static final Logger log = LoggerFactory.getLogger(RabbitConfig.class);

    /** 声明为 Bean 后,Boot 会自动用它替换 RabbitTemplate 和监听容器默认的 JDK 序列化 */
    @Bean
    public MessageConverter messageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    /**
     * 发布端可靠性:
     * confirm  -> 消息有没有到达交换机(ack=true 到达;false 失败,如交换机不存在)
     * returns  -> 到了交换机但没有匹配的队列(需要 mandatory=true)
     */
    @Bean
    public RabbitTemplateCustomizer rabbitTemplateCustomizer() {
        return (RabbitTemplate template) -> {
            template.setConfirmCallback((correlation, ack, cause) ->
                    log.info("[Confirm] id={} ack={} cause={}",
                            correlation == null ? null : correlation.getId(), ack, cause));
            template.setReturnsCallback(returned ->
                    log.warn("[Return] 路由失败 exchange={} routingKey={} code={} text={}",
                            returned.getExchange(), returned.getRoutingKey(),
                            returned.getReplyCode(), returned.getReplyText()));
        };
    }

    /** 手动 ack 的容器工厂:在 @RabbitListener(containerFactory = "manualAckFactory") 中使用 */
    @Bean
    public SimpleRabbitListenerContainerFactory manualAckFactory(
            SimpleRabbitListenerContainerFactoryConfigurer configurer, ConnectionFactory connectionFactory) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        configurer.configure(factory, connectionFactory);
        factory.setAcknowledgeMode(AcknowledgeMode.MANUAL);
        factory.setAdviceChain(); // 手动 ack 由业务自己决定成败,不叠加自动重试
        return factory;
    }
}
