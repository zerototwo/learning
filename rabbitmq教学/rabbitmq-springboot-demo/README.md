# RabbitMQ + Spring Boot 教学示例

Spring Boot 3.3 / Java 17 / Spring AMQP。每个知识点对应一个 REST 接口,调用后看控制台日志和管理后台(http://localhost:15672,guest/guest)。

## 运行

先确保本机 RabbitMQ 已启动(`docker start rabbitmq`),然后:

```bash
cd ~/learning/rabbitmq教学/rabbitmq-springboot-demo
mvn spring-boot:run
```

启动时 `TopologyConfig` 会自动创建所有交换机和队列,到管理后台 Exchanges / Queues 页面就能看到。

## 知识点与演示

| # | 知识点 | 调用 | 预期现象 |
|---|--------|------|----------|
| 1 | 简单模式(默认交换机) | `POST /api/simple?msg=hi` | 消费者打印一条 |
| 2 | 工作队列 + prefetch 能者多劳 | `POST /api/work?count=10` | 快 worker 处理的明显更多 |
| 3 | Fanout 广播 | `POST /api/fanout?msg=通知` | 邮件、短信队列各收到一份 |
| 4 | Direct 精确路由 | `POST /api/direct?key=error` / `key=info` / `key=warning` | error 进 error 队列;info、warning 进 info 队列 |
| 5 | Topic 通配符 + 对象 JSON 序列化 + 注解声明队列 | `POST /api/topic?key=order.pay` / `order.create` / `user.register` | 见下方匹配表 |
| 6 | Headers 交换机 | `POST /api/headers?type=vip&level=gold`(换成 `type=normal` 则收不到) | 只有两个头都匹配才路由 |
| 7 | 死信队列 DLX | 由 8/10/11 触发 | 死信队列日志含 `x-death`(原因、来源队列) |
| 8 | TTL + 队列最大长度 | `POST /api/ttl`(连发 7 次以上) | 超长时最老的被挤出;10 秒后其余过期,都进入死信队列 |
| 9 | 延迟消息(TTL + DLX) | `POST /api/delay?seconds=5` | 5 秒后才被消费 |
| 10 | 消费者重试 + 重试耗尽进 DLX | `POST /api/retry?msg=fail-1` | 间隔 1s/2s 共 3 次尝试,然后进入死信队列 |
| 11 | 手动 ack / nack | `POST /api/manual?msg=ok` 与 `msg=bad` | ok 被 ack;bad 被 nack 进死信队列 |
| 12 | 优先级队列 | `POST /api/priority/send` 再 `POST /api/priority/start` | 按 10,7,5,3,1 顺序消费 |
| 13 | 仲裁队列 Quorum | `POST /api/quorum` | 用法与普通队列相同,管理后台中队列类型为 quorum |
| 14 | RPC 请求/应答 | `POST /api/rpc?msg=hello` | 返回 `已处理: HELLO` |
| 15 | 幂等消费 | `POST /api/idempotent?id=order-1` | 同 id 发两次,只处理一次 |
| 16 | 发布确认 Confirm / Return | `POST /api/confirm?scenario=ok` / `no-route` / `no-exchange` | 见下方 |

### Topic 匹配表

| routingKey | order.* | *.pay | # |
|-----------|:---:|:---:|:---:|
| order.create | ✅ | | ✅ |
| order.pay | ✅ | ✅ | ✅ |
| user.register | | | ✅ |

### 发布确认三种场景

- `ok`:Confirm ack=true
- `no-route`:交换机存在但无匹配队列,触发 Return 回调,同时 Confirm ack=true(消息到了交换机)
- `no-exchange`:Confirm ack=false,Broker 会关闭该 channel(Spring 会自动重建)

## 目录说明

```
~/learning/                          学习总目录,每学一项技术建一个同级目录
└── rabbitmq教学/                    RabbitMQ 学习根目录
    └── rabbitmq-springboot-demo/    本项目(Spring Boot 示例)
        ├── pom.xml                  Maven 依赖
        ├── http/rabbitmq-demo.http  IDEA HTTP Client 请求集合,全部接口一键运行
        ├── README.md                本文件
        └── src/main/
            ├── resources/
            │   └── application.yml  连接、发布确认、prefetch、重试等配置(均有注释)
            └── java/com/example/rabbitdemo/
                ├── RabbitmqDemoApplication.java  启动类
                ├── config/
                │   ├── RabbitNames.java     交换机、队列、路由键常量
                │   ├── TopologyConfig.java  声明队列/交换机/绑定(TTL、死信、优先级、仲裁、延迟)
                │   └── RabbitConfig.java    JSON 转换器、Confirm/Return 回调、手动 ack 容器工厂
                ├── producer/
                │   └── MessageProducer.java 所有发送方式,一个方法对应一个知识点
                ├── consumer/
                │   ├── BasicConsumers.java        简单、工作队列、Fanout、Direct、Headers
                │   ├── TopicConsumers.java        Topic(注解声明队列和绑定)
                │   ├── ReliabilityConsumers.java  死信、延迟、重试、手动 ack、幂等
                │   └── AdvancedConsumers.java     优先级、仲裁队列、RPC
                ├── controller/
                │   └── DemoController.java  每个知识点一个 POST /api/... 接口
                └── model/
                    └── OrderMessage.java    演示用消息体(JSON 收发)
```

本机 RabbitMQ 通过 Docker 运行(容器名 `rabbitmq`),管理后台 http://localhost:15672,账号 guest/guest。

## 生产实践要点

1. **可靠投递三段式**:生产者 confirm + 队列/消息持久化 + 消费者手动 ack。
2. **消息至少投递一次**,消费端必须幂等(15)。
3. **失败处理**:本地重试有限次数 → 进入死信队列 → 人工或定时任务处理,避免无限重入队造成死循环。
4. **延迟消息的坑**:TTL 方案中,队列只检查队头,前面的长延迟消息会阻塞后面的短延迟消息。延迟时间不统一时,改用 `rabbitmq_delayed_message_exchange` 插件。
5. **高可用**:新项目优先用仲裁队列。
6. **容量保护**:设置 `prefetch`,并给队列设最大长度或 TTL,避免消息无限堆积。
7. 想重新演示某个队列时,可以在管理后台 Queues 页面点进去 Purge 清空。如果修改了队列参数(如 TTL),需要先 Delete 该队列,否则会报 `PRECONDITION_FAILED`。

## 注意

本机 RabbitMQ 容器没有挂载数据卷,删除容器后队列数据会丢失(演示用途无影响)。
