package com.example.kafkademo.config;

import java.util.List;

/** 所有 Topic 名称集中管理 */
public final class KafkaNames {
    private KafkaNames() {}

    public static final String SIMPLE = "demo.simple";          // 基础收发、同步/异步发送、消息头
    public static final String KEY = "demo.key";                // 3 分区:相同 key 进同一分区,保证顺序
    public static final String GROUP = "demo.group";            // 3 分区:消费组演示
    public static final String ORDER = "demo.order";            // 3 分区:JSON 对象
    public static final String MANUAL = "demo.manual";          // 手动提交偏移量
    public static final String BATCH = "demo.batch";            // 批量消费
    public static final String RETRY = "demo.retry";            // 重试
    public static final String RETRY_DLT = "demo.retry.DLT";    // 死信 Topic(Spring 约定:原 Topic 名 + .DLT)
    public static final String TX_A = "demo.tx.a";              // 事务:同时写入两个 Topic
    public static final String TX_B = "demo.tx.b";
    public static final String REPLAY = "demo.replay";          // 每次启动从头重读
    public static final String COMPACT = "demo.compact";        // 日志压缩:每个 key 只保留最新值
    public static final String PULL = "demo.pull";              // 原生 KafkaConsumer 拉取 + 自己管理 offset

    public static final List<String> ALL = List.of(SIMPLE, KEY, GROUP, ORDER, MANUAL, BATCH,
            RETRY, RETRY_DLT, TX_A, TX_B, REPLAY, COMPACT, PULL);
}
