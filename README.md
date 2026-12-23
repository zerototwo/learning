# learning

学习各种技术时写的教学示例,一个技术一个目录,每个示例都是可以直接运行的 Spring Boot 项目。详细说明在各自项目的 README 里。

| 目录 | 内容 | 端口 |
|------|------|------|
| [rabbitmq教学/rabbitmq-springboot-demo](rabbitmq教学/rabbitmq-springboot-demo) | RabbitMQ:交换机类型、死信、延迟、重试、手动确认、优先级、RPC、幂等、发布确认 | 8090 |
| [kafka教学/kafka-springboot-demo](kafka教学/kafka-springboot-demo) | Kafka:分区与 Key、消费组、手动提交、批量消费、重试与死信、事务、重读、日志压缩、原生拉取 | 8091 |
| [rocketmq教学/rocketmq-springboot-demo](rocketmq教学/rocketmq-springboot-demo) | RocketMQ:发送方式、Tag/SQL 过滤、顺序、延迟、事务消息、集群/广播、重试与死信、拉模式 | 8092 |

中间件都用 Docker 在本机运行,启动方式见各项目 README。请求集合在各项目的 `http/` 目录,用 IDEA 的 HTTP Client 打开即可运行。
