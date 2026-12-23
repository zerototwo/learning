package com.example.rocketmqdemo.config;

import java.util.Map;

/** Topic、消费组名称集中管理 */
public final class RocketNames {
    private RocketNames() {}

    public static final String PRODUCER_GROUP = "demo-producer-group";

    public static final String SIMPLE = "demo-simple";          // 同步/异步/单向/批量发送
    public static final String FILTER_TAG = "demo-filter-tag";  // Tag 过滤
    public static final String FILTER_SQL = "demo-filter-sql";  // SQL92 属性过滤
    public static final String ORDERLY = "demo-orderly";        // 顺序消息
    public static final String DELAY = "demo-delay";            // 延迟消息
    public static final String TX = "demo-tx";                  // 事务消息
    public static final String CLUSTER = "demo-cluster";        // 集群消费
    public static final String BROADCAST = "demo-broadcast";    // 广播消费
    public static final String RETRY = "demo-retry";            // 消费重试
    public static final String RPC = "demo-rpc";                // 请求-应答
    public static final String ORDER = "demo-order";            // JSON 对象 + 消息 Key
    public static final String PULL = "demo-pull";              // 拉模式 + 自己管理 offset

    public static final String RETRY_GROUP = "demo-retry-group";
    /** 死信 Topic 由 Broker 按 "%DLQ%" + 消费组名 命名,一个消费组一个 */
    public static final String RETRY_DLQ = "%DLQ%" + RETRY_GROUP;

    /** 拉模式的两个消费组,同时也是各自保存 offset 用的 key */
    public static final String PULL_RAW_GROUP = "demo-pull-raw-group";
    public static final String PULL_LITE_GROUP = "demo-pull-lite-group";

    /** 启动时要创建的 Topic -> 队列数 */
    public static final Map<String, Integer> TOPICS = Map.ofEntries(
            Map.entry(SIMPLE, 4), Map.entry(FILTER_TAG, 4), Map.entry(FILTER_SQL, 4),
            Map.entry(ORDERLY, 4), Map.entry(DELAY, 4), Map.entry(TX, 4),
            Map.entry(CLUSTER, 4), Map.entry(BROADCAST, 4), Map.entry(RETRY, 4),
            Map.entry(RPC, 4), Map.entry(ORDER, 4),
            // 拉模式只用 1 个队列:一个队列一个 offset,最容易看清楚(要全局严格有序时也是这么建)
            Map.entry(PULL, 1),
            // 提前建好死信 Topic:Broker 自动创建的死信 Topic 在部分版本里默认不可读,消费前要先改权限
            Map.entry(RETRY_DLQ, 1));
}
