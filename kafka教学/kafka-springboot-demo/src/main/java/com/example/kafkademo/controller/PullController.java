package com.example.kafkademo.controller;

import com.example.kafkademo.producer.MessageProducer;
import com.example.kafkademo.pull.OffsetStore;
import com.example.kafkademo.pull.PullWorker;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** 13 原生拉取 + 自己管理 offset:拉取线程不随应用启动,由这里的接口手动启停 */
@RestController
@RequestMapping("/api/pull")
public class PullController {

    private final MessageProducer producer;
    private final PullWorker worker;
    private final OffsetStore offsetStore;

    public PullController(MessageProducer producer, PullWorker worker, OffsetStore offsetStore) {
        this.producer = producer;
        this.worker = worker;
        this.offsetStore = offsetStore;
    }

    @PostMapping("/send")
    public Map<String, Object> send(@RequestParam(defaultValue = "10") int count) throws Exception {
        return producer.sendPull(count);
    }

    @PostMapping("/start")
    public String start() {
        worker.start();
        return "已启动,从 offset=" + worker.savedOffset() + " 开始拉,看控制台日志";
    }

    @PostMapping("/stop")
    public String stop() {
        worker.stop();
        return "已停止,保存的 offset=" + worker.savedOffset();
    }

    @PostMapping("/reset")
    public String reset(@RequestParam(defaultValue = "0") long offset) {
        return worker.reset(offset)
                ? "offset 已改为 " + offset + ",下次启动从这里开始拉"
                : "正在运行,先停止再改 offset";
    }

    @GetMapping("/status")
    public Status status() {
        long[] range = worker.offsetRange();
        long saved = worker.savedOffset();
        return new Status(range[0], range[1], worker.isRunning(), saved, range[1] - saved, offsetStore.file().toString());
    }

    public record Status(long beginningOffset, long endOffset, boolean running, long savedOffset, long lag,
                         String offsetFile) {}
}
