package com.example.kafkademo.pull;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import org.springframework.stereotype.Component;

/**
 * 消费位置(offset)的存储。自己管理 offset 时,Kafka 不替你记进度,要自己找地方存。
 * 生产里通常存数据库(和业务数据放在同一个事务里)或 Redis,这里用一个本地文件代替,应用重启后还在。
 */
@Component
public class OffsetStore {

    private final Path file = Path.of(System.getProperty("java.io.tmpdir"), "kafka-demo-pull-offsets.properties");
    private final Properties offsets = new Properties();

    public OffsetStore() {
        if (Files.exists(file)) {
            try (InputStream in = Files.newInputStream(file)) {
                offsets.load(in);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    /** 没存过就从 0 开始,也就是从分区最早的消息开始 */
    public synchronized long get(String key) {
        return Long.parseLong(offsets.getProperty(key, "0"));
    }

    public synchronized void save(String key, long offset) {
        offsets.setProperty(key, Long.toString(offset));
        try (OutputStream out = Files.newOutputStream(file)) {
            offsets.store(out, "key = topic-partition, value = next offset to poll");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public Path file() {
        return file;
    }
}
