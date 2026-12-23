package com.example.rocketmqdemo.pull;

import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import org.apache.rocketmq.common.message.MessageExt;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 拉取线程的公共部分:启动、停止、读写 offset。
 * 拉模式没有监听器,消息不会自己送上门,要自己起线程循环去拉。
 */
public abstract class AbstractPullWorker {

    /** 每次最多拉几条 */
    protected static final int BATCH_SIZE = 8;

    protected final Logger log = LoggerFactory.getLogger(getClass());
    protected final String group;
    protected final String nameServer;

    private final OffsetStore offsetStore;
    private volatile Thread thread;
    private volatile boolean stopping;

    protected AbstractPullWorker(String group, String nameServer, OffsetStore offsetStore) {
        this.group = group;
        this.nameServer = nameServer;
        this.offsetStore = offsetStore;
    }

    /** 拉取循环,由子类用各自的 API 实现;keepRunning() 变成 false 时退出 */
    protected abstract void pullLoop() throws Exception;

    public synchronized void start() {
        if (isRunning()) {
            return;
        }
        stopping = false;
        thread = new Thread(this::run, group);
        thread.start();
    }

    @PreDestroy
    public synchronized void stop() {
        if (!isRunning()) {
            return;
        }
        stopping = true;
        thread.interrupt(); // 打断正挂在 Broker 上等新消息的长轮询
        try {
            thread.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** 改写保存的 offset:改小就是重放,改大就是跳过。只能在停止状态下改,否则会被拉取线程覆盖 */
    public synchronized boolean reset(long offset) {
        if (isRunning()) {
            return false;
        }
        offsetStore.save(group, offset);
        return true;
    }

    public boolean isRunning() {
        Thread current = thread;
        return current != null && current.isAlive();
    }

    public long savedOffset() {
        return offsetStore.get(group);
    }

    protected boolean keepRunning() {
        return !stopping;
    }

    protected void saveOffset(long offset) {
        offsetStore.save(group, offset);
    }

    /** 业务处理。真实项目里这一步可能是落库、结算、推送 */
    protected void handle(MessageExt message) {
        log.info("[{}] 处理 offset={} body={}", group, message.getQueueOffset(),
                new String(message.getBody(), StandardCharsets.UTF_8));
    }

    private void run() {
        try {
            pullLoop();
        } catch (Exception e) {
            if (!stopping) { // 停止时被打断属于正常退出
                log.error("[{}] 拉取线程异常退出", group, e);
            }
        }
        log.info("[{}] 已停止,保存的 offset={}", group, savedOffset());
    }
}
