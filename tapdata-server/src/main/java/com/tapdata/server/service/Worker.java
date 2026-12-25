package com.tapdata.server.service;

import java.io.*;
import java.util.*;
import java.util.concurrent.*;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Service;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Service
public class Worker {
    private final ObjectMapper mapper;
    private final String program;
    private final Map<String,Process> running = new ConcurrentHashMap<>();
    private final Semaphore slots = new Semaphore(6);

    public Worker(ObjectMapper mapper) throws IOException {
        this.mapper = mapper;
        program = new ClassPathResource("worker.py").getContentAsString(java.nio.charset.StandardCharsets.UTF_8);
    }

    public JsonNode cursors(String json) {
        return mapper.readTree(json);
    }

    public void stop(String id) {
        Process process = running.get(id);
        if (process != null) process.destroyForcibly();
    }

    public JsonNode call(String id, Map<String,Object> input) {
        if (!slots.tryAcquire()) return error("执行器繁忙，请重试");
        Process process = null;
        try {
            process = new ProcessBuilder(System.getenv().getOrDefault("TAP_PYTHON","python3"), "-c", program)
                    .redirectError(ProcessBuilder.Redirect.DISCARD).start();
            running.put(id,process);
            var stream = process.getInputStream();
            var output = new FutureTask<>(() -> stream.readNBytes(8_100_000));
            Thread.startVirtualThread(output);
            try (var stdin = process.getOutputStream()) {
                mapper.writeValue(stdin,input);
            }
            if (!process.waitFor("run".equals(input.get("action")) ? 600 : 45, TimeUnit.SECONDS)) {
                return error("执行超时，请检查连接或缩小读取范围");
            }
            var result = mapper.readTree(output.get(3,TimeUnit.SECONDS));
            return result != null && result.isObject() ? result : error("执行进程中断");
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return error("执行已中止");
        } catch (Exception ex) {
            return error("无法完成执行，请检查 Python 环境及执行依赖");
        } finally {
            running.remove(id);
            if (process != null && process.isAlive()) process.destroyForcibly();
            slots.release();
        }
    }

    private JsonNode error(String reason) {
        return mapper.createObjectNode().put("error",reason);
    }
}
