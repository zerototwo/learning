# Kafka + Spring Boot 教学示例

Spring Boot 3.3 / Java 17 / Spring for Apache Kafka。每个知识点对应一个 REST 接口,调用后看控制台日志。

## 运行

先确保本机 Kafka 已启动:

```bash
docker start kafka
```

然后在 IDEA 里运行 `KafkaDemoApplication`,或者:

```bash
cd ~/learning/kafka教学/kafka-springboot-demo
mvn spring-boot:run
```

服务端口 8091(和 RabbitMQ 示例的 8090 错开)。请求集合在 `http/kafka-demo.http`,用 IDEA 的 HTTP Client 一键运行。启动时会自动创建所有 Topic,`GET /api/topics` 可以查看分区数。

## 先记住 6 个核心概念

| 概念 | 一句话 |
|------|--------|
| **Topic** | 消息的分类,类似一个"频道" |
| **Partition 分区** | Topic 切成多份并行读写;**只在分区内有序**,分区数决定并行度上限 |
| **Offset 偏移量** | 消息在分区里的序号,消费进度就是记录"读到哪个 offset" |
| **Consumer Group 消费组** | 同组内消费者分摊分区(一个分区同一时刻只给组内一个消费者);不同组各自独立收全量 |
| **Broker** | Kafka 服务节点 |
| **消息不会被消费删除** | 按保留时间/大小清理,所以可以重复读、回溯 |

### 和 RabbitMQ 的核心区别

| | RabbitMQ | Kafka |
|---|---|---|
| 消息模型 | 队列,消费后删除 | 追加日志,消费只是移动游标,消息保留 |
| 路由 | 交换机 + 路由键,很灵活 | 只有 Topic + 分区,靠 key 分区 |
| 顺序 | 单队列单消费者有序 | 分区内有序 |
| 扩展消费 | 多消费者竞争一个队列 | 消费组 + 分区,并行度 ≤ 分区数 |
| 重复消费/回溯 | 难 | 天然支持(改 offset) |
| 擅长 | 业务消息、复杂路由、延迟、优先级 | 海量日志/事件流、大数据管道、高吞吐 |

## 知识点与演示

| # | 知识点 | 调用 | 预期现象 |
|---|--------|------|----------|
| 1 | 异步发送 + 回调 | `POST /api/simple` | 日志打印 `[发送成功] partition offset`,再打印消费日志 |
| 2 | 同步发送 | `POST /api/simple/sync` | 直接返回 partition 和 offset |
| 3 | 消息头 | `POST /api/headers` | 消费日志里有 `traceId=...` |
| 4 | **Key 决定分区** | `POST /api/key?count=3` | 同一个订单总在同一 partition、同一线程,"第 N 步"按顺序出现 |
| 5 | **消费组** | `POST /api/group?count=9` | 组 A 的两个消费者分摊(一个拿 2 个分区,一个拿 1 个);组 B 独立收到全部 9 条。启动日志里有各消费者的分区分配 |
| 6 | JSON 对象 | `POST /api/order` | 返回订单,消费日志打印 `OrderEvent` |
| 7 | **手动提交偏移量** | `POST /api/manual?msg=ok` / `msg=bad-message` | ok 立即提交;bad 每 2 秒重新投递,3 次后放弃 |
| 8 | 批量消费 | `POST /api/batch?count=20` | 分成多批,每批最多 5 条 |
| 9 | **重试 + 死信 Topic** | `POST /api/retry?msg=fail-1` | 间隔 1 秒共处理 3 次,然后出现 `[死信]` 日志,含原 topic/分区/偏移量/异常 |
| 10 | **事务** | `POST /api/tx?fail=false` / `fail=true` | 提交:两个消费者都收到 A、B;回滚:只有 `read_uncommitted` 对照组收到 |
| 11 | 重读(指定偏移量) | `POST /api/replay` 发几条,然后重启应用 | 每次启动都从 offset 0 重新打印 |
| 12 | 日志压缩 | `POST /api/compact` | 见下方 |

### 4 的细节:分区怎么算

`分区 = hash(key) % 分区数`。**同一个 key 永远进同一个分区**,所以只要业务上要求"同一个订单/用户的消息有序",就用订单号/用户 ID 当 key。代价是分区数一旦增加,同一个 key 会落到不同分区,顺序保证会被打破,所以分区数要提前规划。

示例里 4 个订单的落点是固定的:order-A 在分区 2,order-D 在分区 1,order-B 和 order-C 共用分区 0。key 的数量多于分区数时,必然有 key 共用分区,但每个 key 自己的顺序不受影响。

不带 key 的消息,生产者会尽量把一批消息粘在同一个分区,再换下一个,整体均匀分布但没有顺序保证。

### 5 的细节:消费组

- 消费组内消费者数量**超过分区数**,多出来的消费者闲置。`demo.group` 有 3 个分区,组 A 有 2 个消费者,所以一个消费者拿 2 个分区。
- 想提速:增加分区,同时增加消费者(`concurrency`)。
- 有消费者加入或退出时,会触发**再均衡(rebalance)**,分区重新分配,期间消费会短暂暂停。
- 启动日志里的 `group-A: partitions assigned: [demo.group-0, ...]` 能看到每个消费者实际分到了哪些分区。

### 7 的细节:偏移量提交

Kafka 不是逐条 ack,而是**提交偏移量**:"这个分区我读到了 offset N"。提交时机决定语义:

| 先后顺序 | 崩溃后果 | 语义 |
|------|------|------|
| 先处理,后提交 | 可能重复处理 | **至少一次**(默认推荐,配合幂等) |
| 先提交,后处理 | 可能丢消息 | 至多一次 |

提交是**累积的**:提交 offset 10 等于确认了 10 之前的所有消息,所以单条消息失败不能"跳过它只确认后面的"。这也是示例里失败消息要重试到放弃、而不是简单不 ack 的原因。

### 9 的细节:重试和死信

- 重试由 Spring 的 `DefaultErrorHandler` 在消费者本地进行,是**阻塞重试**:重试期间该分区后面的消息都在等待。
- 重试耗尽后,`DeadLetterPublishingRecoverer` 把消息发到 `原Topic.DLT`,头里带着失败原因。
- 如果不想阻塞主流程,可以用 `@RetryableTopic`,它把重试放到独立的重试 Topic 里,本示例没有演示。

### 10 的细节:事务

`txKafkaTemplate.executeInTransaction` 让多条消息**原子写入**:要么全部对消费者可见,要么全部不可见。消费者要设置 `isolation.level=read_committed` 才会过滤掉未提交和已回滚的消息(默认 `read_uncommitted`)。

回滚演示在抛异常前调用了 `flush()`。回滚的消息要先真正写入 Broker,`read_uncommitted` 才读得到;不 flush 的话,消息还在客户端缓冲区里就被丢弃,两个消费者都收不到(实测如此)。

注意:Kafka 事务只保证"写入 Kafka"这一段原子,不能把数据库操作和 Kafka 发送放进同一个事务。需要的话要用本地消息表或事务发件箱模式。

### 12 的细节:日志压缩(Log Compaction)

普通 Topic 按时间删除旧消息;压缩 Topic 是**每个 key 只保留最新一条**,适合"状态快照"(用户最新资料、配置)。

观察方法(压缩是后台异步进行的,下面的数字是在本机 Kafka 4.3.1 上实测的):

1. `POST /api/compact`,3 个 key 各写入 v1 到 v5,共 15 条。
2. 等 10 秒,再调一次 `/api/compact`,此时共 30 条。第二次写入会让第一批所在的段关闭,**只有已关闭的段才会被压缩,当前活跃段不会**。
3. 再等约 40 秒,用命令行看内容:

```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic demo.compact --from-beginning --property print.key=true --timeout-ms 5000
```

结果剩 18 条:第一批只剩每个 key 的 v5(3 条),第二批还在活跃段里,15 条原样保留。示例里把压缩阈值调得很小,生产环境默认值大得多。

## 用命令行观察

```bash
# 看消费组和消费进度(LAG = 还没消费的消息数)
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group group-A
```

```bash
# 看所有消费组
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
```

```bash
# 看 Topic 详情(分区、leader、副本)
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic demo.group
```

```bash
# 从头读一个 Topic,同时显示分区和偏移量
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic demo.key --from-beginning --property print.key=true --property print.partition=true --property print.offset=true --timeout-ms 5000
```

## 目录说明

```
~/learning/                          学习总目录
└── kafka教学/                       Kafka 学习根目录
    └── kafka-springboot-demo/       本项目
        ├── pom.xml                  Maven 依赖(spring-kafka)
        ├── README.md                本文件
        ├── http/kafka-demo.http     IDEA HTTP Client 请求集合
        └── src/main/
            ├── resources/application.yml   只有端口、连接地址、日志级别
            └── java/com/example/kafkademo/
                ├── KafkaDemoApplication.java  启动类
                ├── config/
                │   ├── KafkaNames.java    Topic 名称常量
                │   └── KafkaConfig.java   全部 Kafka 配置都在这里用代码写:Topic 声明、
                │                          三种 KafkaTemplate(String/JSON/事务)、消费者工厂、
                │                          默认/手动提交/批量/JSON 容器工厂、重试死信错误处理
                ├── producer/
                │   └── MessageProducer.java  所有发送方式,一个方法对应一个知识点
                ├── consumer/
                │   ├── BasicConsumers.java        基础、Key 与分区、消费组、JSON
                │   └── ReliabilityConsumers.java  手动提交、批量、重试与死信、事务、重读
                ├── controller/
                │   └── DemoController.java   每个知识点一个 /api/... 接口
                └── model/
                    └── OrderEvent.java       演示用消息体
```

## 生产实践要点

1. **不丢消息**:生产者 `acks=all` + 幂等 + 重试;Topic 副本数 ≥ 3 且 `min.insync.replicas=2`;消费者处理完再提交偏移量。(本机单节点只能设 1 个副本。)
2. **不重复处理**:Kafka 默认至少一次,重复是常态,消费端必须幂等(参考 RabbitMQ 示例里的幂等章节)。
3. **要顺序就用 key**:同一业务实体用同一个 key;并提前规划好分区数。
4. **消费积压**:先看 `LAG`,再决定加消费者(不超过分区数)、加分区、或让单条处理更快。
5. **毒药消息**:反序列化失败要用 `ErrorHandlingDeserializer` 包起来,否则消费者会卡死在这条消息上。
6. **Topic 配置变更**:已存在的 Topic 重新声明不会修改配置(只会增加分区),需要改配置请用命令行或先删除。

## 注意

本机 Kafka 容器没有挂载数据卷,删除容器后所有 Topic 和消息都会丢失(演示用途无影响)。
