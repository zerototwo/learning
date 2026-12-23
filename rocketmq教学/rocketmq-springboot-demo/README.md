# RocketMQ + Spring Boot 教学示例

Spring Boot 3.3 / Java 17 / rocketmq-spring-boot-starter 2.3.6(客户端 5.3.2)。每个知识点对应一个 REST 接口,调用后看控制台日志。

## 运行

先确保本机 RocketMQ 已启动(NameServer 和 Broker 两个容器):

```bash
docker start rocketmq-namesrv rocketmq-broker
```

然后在 IDEA 里运行 `RocketmqDemoApplication`,或者:

```bash
cd ~/learning/rocketmq教学/rocketmq-springboot-demo
mvn spring-boot:run
```

服务端口 8092。请求集合在 `http/rocketmq-demo.http`。启动时会自动创建所有 Topic。

RocketMQ 客户端自己的日志不打到控制台,在 `~/logs/rocketmqlogs/rocketmq_client.log`,连不上 Broker 时先看这里。

## 先记住这些核心概念

| 概念 | 一句话 |
|------|--------|
| **NameServer** | 注册中心。Broker 把自己的地址和 Topic 路由注册上来,客户端从这里查"Topic 在哪台 Broker" |
| **Broker** | 真正存消息、收发消息的服务 |
| **Topic** | 消息的一级分类 |
| **MessageQueue 队列** | Topic 下分成多个队列,相当于 Kafka 的分区;**只在队列内有序** |
| **Tag** | Topic 下的二级分类,消费者可以按 Tag 过滤 |
| **Key** | 消息的业务标识(如订单号),用来查消息、做幂等 |
| **生产者组 / 消费者组** | 同组消费者共同消费一个 Topic;事务回查时 Broker 也按生产者组找生产者 |
| **订阅关系一致** | 同一个消费组内,所有消费者订阅的 Topic 和 Tag 必须完全相同,否则消息会莫名丢失 |

### 三种消息队列怎么选

| | RabbitMQ | Kafka | RocketMQ |
|---|---|---|---|
| 消息模型 | 交换机 + 队列,消费后删除 | 分区日志,保留可回溯 | Topic + 队列,保留可回溯 |
| 路由/过滤 | 交换机路由最灵活 | 只有 Topic + 分区 | Tag、SQL 属性过滤(在 Broker 端) |
| 延迟消息 | TTL + 死信,或插件 | 不支持 | 原生支持(任意时长) |
| 事务消息 | 不支持(只有发布确认) | 只保证写入 Kafka 的原子性 | 原生支持,带回查,能和本地数据库事务配合 |
| 顺序消息 | 单队列单消费者 | 分区内有序 | 队列内有序 + 顺序消费模式 |
| 重试和死信 | 自己配死信交换机 | 靠客户端框架实现 | 原生支持,自带重试队列和死信队列 |
| 擅长 | 复杂路由、中小规模业务消息 | 海量日志、流式数据管道 | 交易类业务消息(订单、支付) |

## 知识点与演示

| # | 知识点 | 调用 | 预期现象 |
|---|--------|------|----------|
| 1 | 同步发送 | `POST /api/sync` | 返回 `SEND_OK`、msgId、队列号、偏移量 |
| 2 | 异步发送 | `POST /api/async` | 日志打印 `[异步发送成功]` |
| 3 | 单向发送 | `POST /api/oneway` | 没有任何发送结果,只有消费日志 |
| 4 | 批量发送 | `POST /api/batch?count=5` | 一次发送,消费者收到 5 条独立消息 |
| 5 | **Tag 过滤** | `POST /api/tag?tag=pay` / `create` / `refund` / `other` | pay、create 到订单服务;refund 到退款服务;other 没人收 |
| 6 | **SQL92 过滤** | `POST /api/sql?amount=150&region=east` | 只有 amount>100 且 region=east 的才收到 |
| 7 | **顺序消息** | `POST /api/orderly` | 每个订单的步骤按 1创建、2支付、3发货、4完成 的顺序出现 |
| 8 | **延迟消息** | `POST /api/delay?seconds=10`、`POST /api/delay/level?level=3` | 日志打印实际延迟的秒数 |
| 9 | **事务消息** | `POST /api/tx?action=commit` / `rollback` / `unknown` | 提交:立刻收到;回滚:收不到;未知:约 10~20 秒后回查,然后收到 |
| 10 | **集群消费 / 广播消费** | `POST /api/cluster?count=8`、`POST /api/broadcast` | 集群:A、B 分摊 8 条;广播:A、B 各收到一份 |
| 11 | **消费重试 + 死信队列** | `POST /api/retry?msg=fail-1` | 间隔 5 秒共处理 3 次,然后出现 `[死信]` 日志 |
| 12 | 请求-应答 | `POST /api/rpc?msg=hello` | 返回 `已处理: HELLO` |
| 13 | JSON 对象 + 消息 Key | `POST /api/order` | 返回订单,消费日志打印 `OrderEvent` |
| 14 | **拉模式 + 自己管理 offset** | `POST /api/pull/send`、`/api/pull/raw/start`、`/stop`、`/reset`,`GET /api/pull/status` | 停掉再启动从上次的位置继续;改 offset 可以重放或跳过 |

### 1~3 的细节:三种发送方式

| 方式 | 等结果吗 | 可靠性 | 速度 | 用在哪 |
|------|------|------|------|------|
| 同步 `syncSend` | 等 | 高 | 慢 | 绝大多数业务消息 |
| 异步 `asyncSend` | 不等,回调通知 | 高 | 快 | 链路对耗时敏感 |
| 单向 `sendOneWay` | 不等,也不通知 | 可能丢 | 最快 | 日志采集 |

### 5、6 的细节:消息过滤

过滤在 **Broker 端**完成,不匹配的消息不会发给消费者,省网络流量。

- **Tag 过滤:** 发送时写 `Topic:Tag`,订阅时写 `tagA || tagB`。一条消息只能有一个 Tag。
- **SQL92 过滤:** 按消息的自定义属性过滤,支持 `>`、`<`、`=`、`BETWEEN`、`IN`、`AND`、`OR`、`IS NULL`。需要 Broker 配置 `enablePropertyFilter=true`(本机容器已开)。
- 订单服务和退款服务订阅的 Tag 不同,所以必须是**两个消费组**,这就是"订阅关系一致"。

### 7 的细节:顺序消息

要同时满足两个条件:

1. **发送端:** `syncSendOrderly(topic, msg, hashKey)`,hashKey 相同的消息进同一个队列。
2. **消费端:** `consumeMode = ConsumeMode.ORDERLY`,一个队列同一时刻只有一个线程消费。

默认的并发消费会用多个线程处理同一个队列,即使消息在队列里有序,处理顺序也会乱。顺序消费时一条消息失败会阻塞这个队列后面的消息,所以失败处理要谨慎。

### 8 的细节:延迟消息

- **5.x 定时消息:** `syncSendDelayTimeSeconds` 可以指定任意秒数(Broker 默认最长 3 天)。
- **4.x 延迟级别:** 只有 18 个固定档位:`1s 5s 10s 30s 1m 2m 3m 4m 5m 6m 7m 8m 9m 10m 20m 30m 1h 2h`,级别 3 就是 10 秒。

和 RabbitMQ 的 TTL + 死信方案相比,这是原生功能,没有队头阻塞的问题。

### 9 的细节:事务消息

解决的问题:**本地数据库操作和发消息要么都成功,要么都不成功**(比如"订单改为已支付"和"通知发货")。

```
① 发半消息(消费者看不到)
② 执行本地事务(executeLocalTransaction)
③ 返回 COMMIT  → 半消息变成正式消息,消费者收到
   返回 ROLLBACK → 半消息被删除
   返回 UNKNOWN 或应用宕机没回应
        ↓
④ Broker 定时回查(checkLocalTransaction),直到拿到明确结果
```

- 回查逻辑要能查到本地事务的真实结果(通常是按订单号查数据库)。
- 本机 Broker 把回查间隔调成了 10 秒(默认 60 秒),方便观察。
- 事务消息只保证"本地事务 + 发消息"一致,消费端仍然要靠重试和幂等保证最终一致。

### 10 的细节:集群消费和广播消费

| | 集群(默认) | 广播 |
|---|---|---|
| 同组内每条消息 | 只被一个消费者处理 | 每个消费者都处理 |
| 消费进度 | 存在 Broker | 存在消费者本地 |
| 失败重试 | 支持 | 不支持 |
| 用途 | 业务处理、负载均衡 | 刷新本地缓存、通知所有实例 |

想让多个系统都收到同一条消息,正常做法是**每个系统一个消费组**(都用集群模式),不是用广播。

示例里同组的两个消费者在同一个进程中,所以各自指定了 `instanceName` 来模拟两个应用实例。

### 11 的细节:重试和死信

- 监听方法抛异常就算消费失败,消息被发回 Broker 的重试队列(`%RETRY%消费组名`),过一段时间重新投递。
- 默认最多重试 16 次,间隔逐次拉长(10s、30s、1m ... 2h)。示例改成重试 2 次、间隔 5 秒,方便观察。
- 重试耗尽后进入死信队列 `%DLQ%消费组名`,不会再自动投递,需要单独订阅或人工处理。
- **坑:** Broker 自动创建的死信 Topic,在部分版本里默认只可写不可读,订阅了也收不到。示例在启动时就把它建好(可读可写),避开这个问题。
- 重试是 Broker 重新投递,期间不阻塞其他消息(顺序消费除外)。

### 14 的细节:拉模式,自己管理消费位置

前面 13 个知识点都是**推模式**:写一个监听器,消息自己送上门,消费到哪了由 Broker 按消费组记着。拉模式反过来:自己起线程去拉,**从哪个 offset 开始拉、拉完进度存哪里,都由你决定**。

| | 推模式(`@RocketMQMessageListener`) | 拉模式(本节) |
|---|---|---|
| 谁发起 | 客户端内部线程拉到后回调监听器(底层其实也是长轮询拉取) | 你的线程主动调用拉取方法 |
| 消费进度存哪 | Broker,按消费组记录 | 自己存:Redis、数据库、文件 |
| 拉哪个队列 | 同组消费者之间自动分配(重平衡) | 自己指定 |
| 失败重试、死信 | 自带 | 没有,自己处理 |
| 积压监控 | 控制台、`consumerProgress` 直接能看 | Broker 不知道真实进度,要自己算 |

**什么时候用拉模式:** 进度要和业务状态绑在一起(比如程序重启后先从数据库恢复状态,再从对应的 offset 接着拉);要精确控制起点(回放、对账、补数据);单队列严格有序的流水(撮合结果、结算、binlog 同步);想按自己的节奏批量取。一般的业务消息用推模式就够了。

**演示步骤**(`mode` 取 `raw` 或 `lite`,拉取线程不随应用启动,要手动启停):

1. `POST /api/pull/send?count=10` 发 10 条,`GET /api/pull/status` 看到 `lag=10`。
2. `POST /api/pull/raw/start`,日志打印 offset 0~9 的 10 条,`savedOffset` 变成 10。
3. `POST /api/pull/raw/stop`,再发 5 条,再 `start`:只处理 offset 10~14,这就是**断点续拉**。
4. 停止后 `POST /api/pull/raw/reset?offset=3` 再启动:offset 3 之后的消息重新处理一遍,这就是**重放**。
5. 停止后 `reset?offset=999999` 再启动:日志出现 `不在队列范围 [0, 15] 内,按 Broker 的纠正从 15 继续`。
6. 把 `raw` 换成 `lite` 再走一遍。两个线程用不同的消费组、各存各的 offset,互不影响。第 5 步在 `lite` 下表现不同:`seek` 直接报错,线程不启动,要先把 offset 改回合法值。

offset 保存在本地文件里(路径见 `status` 接口的 `offsetFile`),重启应用后进度还在。

**写拉模式要守的几条规矩:**

- **先处理,后保存 offset。** 处理到一半崩溃,重启后这一批会再来一遍(至少一次),不会丢。反过来先保存再处理,崩溃就丢消息。
- **消息"交给下游"不等于"处理完"。** 如果拉到后只是放进内存队列、线程池就去保存 offset,进程一挂,队列里没处理的就丢了。要等真正处理完(比如落库成功)再推进 offset。
- **重复不可避免,处理要幂等。** 最稳的做法是把 offset 和业务结果放在同一个数据库事务里一起提交。
- **下一个 offset 以 Broker 返回的 `getNextBeginOffset()` 为准,不要自己算 `offset + 条数`。** 平时两者相等,但带 Tag 过滤时被过滤掉的消息不会返回、offset 却要跳过它们;越界时 Broker 给的是纠正后的位置。
- **每种 `PullStatus` 都要处理。** 尤其是 `OFFSET_ILLEGAL`:消息过期被删、Broker 数据重建后,保存的 offset 可能不在队列范围内。不处理的话会原地空转,一条也拉不到。
- **一个队列同一时间只能有一个线程在拉。** 没有重平衡帮你分配,多实例部署要自己保证(分布式锁,或者固定由某一个实例负责)。
- **自己做积压监控。** 实测:原始 API 的消费组在 `consumerProgress` 里查不到进度;Lite 的消费组能查到,但全部消费完之后显示的 Consumer Offset 仍是 0、Diff 等于全部消息数。真实积压 = 队列最大 offset - 自己保存的 offset,`status` 接口就是这么算的。

**两套 API 对照:**

| | `DefaultMQPullConsumer`(`RawPullWorker`) | `DefaultLitePullConsumer`(`LitePullWorker`) |
|---|---|---|
| 状态 | 已标记过时,老项目里常见 | 4.6 起提供,官方推荐 |
| 指定队列 | 每次拉取都传 `MessageQueue` | `assign(队列)` 一次 |
| 指定位置 | 每次拉取都传 offset | `seek(队列, offset)` 一次,之后客户端内部往后推 |
| 取消息 | `pullBlockIfNotFound(...)` 返回 `PullResult`,要自己判断状态 | `poll(超时)` 直接返回消息列表,没有就是空列表 |
| 下一个位置 | `PullResult.getNextBeginOffset()` | 最后一条的 `getQueueOffset() + 1` |
| offset 越界 | 返回 `OFFSET_ILLEGAL` 和纠正后的位置 | `seek` 抛异常,自己决定从哪开始 |
| 进度存 Broker | 不支持自动 | 可选:`setAutoCommit(true)` 就交给 Broker 管,示例关掉了 |

`pullBlockIfNotFound` 是**长轮询**:没有新消息时请求挂在 Broker 上(最多 20 秒),有消息立刻返回。所以拉模式并不慢,也不用自己 `sleep` 轮询。

## 用命令行观察

```bash
# 集群和 Broker 状态
docker exec rocketmq-broker sh mqadmin clusterList -n rocketmq-namesrv:9876
```

```bash
# 所有 Topic(能看到 %RETRY%、%DLQ% 开头的重试和死信 Topic)
docker exec rocketmq-broker sh mqadmin topicList -n rocketmq-namesrv:9876
```

```bash
# 某个消费组的消费进度(Diff = 积压的消息数)
docker exec rocketmq-broker sh mqadmin consumerProgress -g demo-simple-group -n rocketmq-namesrv:9876
```

```bash
# 按 Key 查消息(把 订单号 换成 /api/order 返回的 orderId)
docker exec rocketmq-broker sh mqadmin queryMsgByKey -t demo-order -k 订单号 -n rocketmq-namesrv:9876
```

## 目录说明

```
~/learning/                             学习总目录
└── rocketmq教学/                       RocketMQ 学习根目录
    └── rocketmq-springboot-demo/       本项目
        ├── pom.xml                     Maven 依赖(rocketmq-spring-boot-starter)
        ├── README.md                   本文件
        ├── http/rocketmq-demo.http     IDEA HTTP Client 请求集合
        └── src/main/
            ├── resources/application.yml   只有端口、NameServer 地址、日志级别
            └── java/com/example/rocketmqdemo/
                ├── RocketmqDemoApplication.java  启动类
                ├── config/
                │   ├── RocketNames.java    Topic、消费组名称常量,以及要创建的 Topic 清单
                │   └── RocketConfig.java   用代码配置生产者(超时、重试次数),启动时创建 Topic
                ├── producer/
                │   └── MessageProducer.java  所有发送方式,一个方法对应一个知识点
                ├── consumer/
                │   ├── BasicConsumers.java        基础收发、Tag/SQL 过滤、顺序、延迟、集群/广播、JSON
                │   └── ReliabilityConsumers.java  事务监听器与消费者、重试与死信、请求-应答
                ├── pull/                     拉模式(知识点 14)
                │   ├── OffsetStore.java          保存 offset 的地方,用本地文件模拟 Redis
                │   ├── AbstractPullWorker.java   拉取线程的启动、停止、读写 offset
                │   ├── RawPullWorker.java        原始 API:每次拉取自己传 offset
                │   └── LitePullWorker.java       推荐 API:assign + seek + poll
                ├── controller/
                │   ├── DemoController.java   知识点 1~13,每个一个 POST /api/... 接口
                │   └── PullController.java   知识点 14,/api/pull/... 发送、启停拉取线程、改 offset、看进度
                └── model/
                    └── OrderEvent.java       演示用消息体
```

消费者的配置(消费组、过滤、顺序/并发、重试次数)直接写在各自的 `@RocketMQMessageListener` 注解上。

## 本机 RocketMQ 环境

| 容器 | 作用 | 端口 |
|------|------|------|
| `rocketmq-namesrv` | NameServer | 9876 |
| `rocketmq-broker` | Broker(5.3.1) | 10911、10909 |
| `rocketmq-dashboard` | 网页控制台,浏览器打开 http://localhost:8180 | 8180 |
| `rocketmq-dashboard-proxy` | 转发小容器,见下 | 无 |

Broker 启动时写入的配置:

| 配置 | 值 | 为什么 |
|------|------|------|
| `brokerIP1` | `127.0.0.1` | Broker 在容器里,默认会把容器内网地址注册到 NameServer,本机程序连不上。这是 Docker 部署最常见的坑 |
| `enablePropertyFilter` | `true` | 开启 SQL92 过滤 |
| `transactionCheckInterval` | `10000` | 事务回查间隔 10 秒,方便演示 |
| `autoCreateTopicEnable` | `true` | 允许自动创建 Topic,生产环境应关闭 |

没有挂载数据卷,删除容器后 Topic 和消息都会丢失(演示用途无影响)。

**控制台(RocketMQ Dashboard)**:Topic、消息(按 Topic + 时间,或按 Key / 消息 ID 查)、消费组积压、死信、Broker 状态都能看。拉模式(知识点 14)的真实进度这里也看不到,以 `GET /api/pull/status` 为准。

为什么多一个 `rocketmq-dashboard-proxy`:Broker 注册到 NameServer 的地址是 `127.0.0.1`(为了本机程序能连),Dashboard 在容器里连这个地址会连到自己。代理容器和 Dashboard 共用网络,把容器内的 127.0.0.1:10909、10911 转发到 Broker。

```bash
# 启动顺序:先 Dashboard,再代理(代理依赖 Dashboard 的网络)
docker start rocketmq-dashboard && docker start rocketmq-dashboard-proxy
```

```bash
# 重建 Dashboard 后,代理也要重建;不需要控制台时直接停掉
docker rm -f rocketmq-dashboard-proxy rocketmq-dashboard
```

## 生产实践要点

1. **不丢消息:** 同步发送并检查 `SEND_OK`;Broker 用同步刷盘和主从同步;消费成功才返回(不抛异常)。
2. **不重复处理:** RocketMQ 保证至少投递一次,重试、网络抖动都会造成重复,消费端必须幂等(用消息 Key 或业务唯一键去重)。
3. **订阅关系一致:** 同组消费者的 Topic、Tag、过滤表达式必须相同,改订阅时要换消费组名或同时发布。
4. **顺序消息只保证队列内有序:** 同一业务实体用同一个 hashKey;Broker 宕机或队列数变化时顺序可能被打破。
5. **死信要有人管:** 监控 `%DLQ%` 开头的 Topic,有消息就告警。
6. **Topic 和消费组提前创建:** 生产环境关闭 `autoCreateTopicEnable`,由运维统一创建。
7. **拉模式自己管 offset 时:** 处理完再推进 offset,下一个位置用 Broker 返回的,越界要有处理,积压自己监控(见知识点 14)。
