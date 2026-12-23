package com.example.rocketmqdemo.controller;

import static com.example.rocketmqdemo.config.RocketNames.PULL;

import com.example.rocketmqdemo.producer.MessageProducer;
import com.example.rocketmqdemo.pull.AbstractPullWorker;
import com.example.rocketmqdemo.pull.LitePullWorker;
import com.example.rocketmqdemo.pull.OffsetStore;
import com.example.rocketmqdemo.pull.RawPullWorker;
import java.util.Map;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** 14 拉模式:拉取线程不随应用启动,由这里的接口手动启停。mode 取 raw(原始 API)或 lite(推荐 API) */
@RestController
@RequestMapping("/api/pull")
public class PullController {

    private final MessageProducer producer;
    private final RocketMQTemplate template;
    private final OffsetStore offsetStore;
    private final Map<String, AbstractPullWorker> workers;

    public PullController(MessageProducer producer, RocketMQTemplate template, OffsetStore offsetStore,
                          RawPullWorker raw, LitePullWorker lite) {
        this.producer = producer;
        this.template = template;
        this.offsetStore = offsetStore;
        this.workers = Map.of("raw", raw, "lite", lite);
    }

    @PostMapping("/send")
    public Map<String, Object> send(@RequestParam(defaultValue = "10") int count) {
        return producer.sendPull(count);
    }

    @PostMapping("/{mode}/start")
    public String start(@PathVariable String mode) {
        AbstractPullWorker worker = worker(mode);
        worker.start();
        return mode + " 已启动,从 offset=" + worker.savedOffset() + " 开始拉,看控制台日志";
    }

    @PostMapping("/{mode}/stop")
    public String stop(@PathVariable String mode) {
        AbstractPullWorker worker = worker(mode);
        worker.stop();
        return mode + " 已停止,保存的 offset=" + worker.savedOffset();
    }

    @PostMapping("/{mode}/reset")
    public String reset(@PathVariable String mode, @RequestParam(defaultValue = "0") long offset) {
        return worker(mode).reset(offset)
                ? mode + " 的 offset 已改为 " + offset + ",下次启动从这里开始拉"
                : mode + " 正在运行,先停止再改 offset";
    }

    /** Broker 不知道拉模式的消费进度,积压(lag)要自己算:队列最大 offset - 自己保存的 offset */
    @GetMapping("/status")
    public Overview status() throws MQClientException {
        DefaultMQProducer client = template.getProducer();
        MessageQueue queue = client.fetchPublishMessageQueues(PULL).get(0);
        long max = client.maxOffset(queue);
        return new Overview(client.minOffset(queue), max, describe("raw", max), describe("lite", max),
                offsetStore.file().toString());
    }

    private WorkerStatus describe(String mode, long queueMaxOffset) {
        AbstractPullWorker worker = workers.get(mode);
        long saved = worker.savedOffset();
        return new WorkerStatus(worker.isRunning(), saved, queueMaxOffset - saved);
    }

    private AbstractPullWorker worker(String mode) {
        AbstractPullWorker worker = workers.get(mode);
        if (worker == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "mode 只能是 raw 或 lite");
        }
        return worker;
    }

    public record WorkerStatus(boolean running, long savedOffset, long lag) {}

    public record Overview(long queueMinOffset, long queueMaxOffset, WorkerStatus raw, WorkerStatus lite,
                           String offsetFile) {}
}
