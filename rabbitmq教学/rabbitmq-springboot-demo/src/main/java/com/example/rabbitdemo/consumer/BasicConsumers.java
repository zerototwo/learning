package com.example.rabbitdemo.consumer;

import static com.example.rabbitdemo.config.RabbitNames.*;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/** 基础模式消费者:简单 / 工作队列 / Fanout / Direct / Headers */
@Component
public class BasicConsumers {

    private static final Logger log = LoggerFactory.getLogger(BasicConsumers.class);

    // 1 简单模式
    @RabbitListener(queues = SIMPLE_QUEUE)
    public void simple(String msg) {
        log.info("[Simple] 收到: {}", msg);
    }

    // 2 工作队列:两个消费者竞争同一个队列,消息只会被其中一个处理。
    //   prefetch=1 + worker1 更快 => worker1 处理得更多(能者多劳)
    @RabbitListener(queues = WORK_QUEUE)
    public void worker1(String msg) throws InterruptedException {
        Thread.sleep(100);
        log.info("[Work-快] 处理完: {}", msg);
    }

    @RabbitListener(queues = WORK_QUEUE)
    public void worker2(String msg) throws InterruptedException {
        Thread.sleep(800);
        log.info("[Work-慢] 处理完: {}", msg);
    }

    // 3 Fanout:一条消息,两个队列各收到一份
    @RabbitListener(queues = FANOUT_EMAIL_QUEUE)
    public void fanoutEmail(String msg) {
        log.info("[Fanout-邮件] {}", msg);
    }

    @RabbitListener(queues = FANOUT_SMS_QUEUE)
    public void fanoutSms(String msg) {
        log.info("[Fanout-短信] {}", msg);
    }

    // 4 Direct:error -> error 队列;info/warning -> info 队列
    @RabbitListener(queues = DIRECT_INFO_QUEUE)
    public void directInfo(String msg) {
        log.info("[Direct-info队列] {}", msg);
    }

    @RabbitListener(queues = DIRECT_ERROR_QUEUE)
    public void directError(String msg) {
        log.error("[Direct-error队列] {}", msg);
    }

    // 6 Headers:参数用 Message 可以拿到完整的消息头和属性
    @RabbitListener(queues = HEADERS_QUEUE)
    public void headers(Message message) {
        log.info("[Headers] body={} headers={}", new String(message.getBody()),
                message.getMessageProperties().getHeaders());
    }
}
