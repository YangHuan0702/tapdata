package com.tapdata.server.service;

import com.tapdata.engine.LogSanitizer;
import io.fabric8.kubernetes.api.model.ContainerStatus;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.client.KubernetesClient;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.*;

@Service
@Slf4j
public class FlinkLogCollector {
    private static final int MAX_BYTES = 65536;
    private static final String CONTAINER = "flink-main-container";
    private final KubernetesClient client;
    private final JdbcClient db;
    private final String namespace;
    private final ExecutorService workers = Executors.newFixedThreadPool(2);
    private final Map<String, CompletableFuture<Void>> active = new ConcurrentHashMap<>();

    public FlinkLogCollector(KubernetesClient client, JdbcClient db,
                             @Value("${kubernetes.namespace}") String namespace) {
        this.client = client;
        this.db = db;
        this.namespace = namespace;
    }

    @PreDestroy
    void stop() {
        workers.shutdownNow();
    }

    // A slow Kubernetes log endpoint must not block normal reconciliation.
    void capture(OperatorDispatcher.Job job, boolean last) {
        var task = active.compute(job.id(), (id, current) -> {
            if (current == null || current.isDone()) return CompletableFuture.runAsync(() -> collect(job), workers);
            return last ? current.thenRunAsync(() -> collect(job), workers) : current;
        });
        task.whenComplete((result, failure) -> active.remove(job.id(), task));
        if (!last) return;
        try {
            task.get(3, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException e) {
            log.warn("未能在结束前完成日志采集 executionId={}", job.id(), e);
        }
    }

    void collect(OperatorDispatcher.Job job) {
        try {
            var pods = client.pods().inNamespace(namespace).withLabel("app", job.operatorName()).list();
            for (Pod pod : pods.getItems()) {
                String name = pod.getMetadata().getName();
                if (!name.startsWith(job.operatorName() + "-") || pod.getStatus() == null) continue;
                String component = pod.getMetadata().getLabels().getOrDefault("component", "Flink");
                for (var status : pod.getStatus().getContainerStatuses()) {
                    if (!CONTAINER.equals(status.getName())) continue;
                    int restart = status.getRestartCount() == null ? 0 : status.getRestartCount();
                    if (restart > 0) read(job.id(), name, component, restart - 1, true);
                    String waiting = waitingReason(status);
                    if (waiting == null) read(job.id(), name, component, restart, false);
                    else save(job.id(), name, component, restart, waiting);
                }
            }
        } catch (RuntimeException e) {
            log.warn("无法采集 Flink 日志 executionId={} 原因={}", job.id(), OperatorDispatcher.reason(e));
        }
    }

    private static String waitingReason(ContainerStatus status) {
        var state = status.getState();
        if (state == null || state.getWaiting() == null) return null;
        var waiting = state.getWaiting();
        return waiting.getReason() + " " + (waiting.getMessage() == null ? "" : waiting.getMessage());
    }

    private void read(String id, String name, String component, int restart, boolean previous) {
        try {
            var logs = client.pods().inNamespace(namespace).withName(name).inContainer(CONTAINER).usingTimestamps();
            var source = previous ? logs.terminated() : logs.limitBytes(MAX_BYTES);
            String content = source.tailingLines(300).withLogWaitTimeout(1).getLog();
            if (content != null && !content.isBlank()) save(id, name, component, restart, content);
        } catch (RuntimeException e) {
            log.warn("无法读取容器日志 pod={} restart={} 原因={}", name, restart, OperatorDispatcher.reason(e));
        }
    }

    static String tail(String content) {
        byte[] bytes = LogSanitizer.clean(content).getBytes(StandardCharsets.UTF_8);
        int start = Math.max(0, bytes.length - MAX_BYTES);
        while (start < bytes.length && (bytes[start] & 0xc0) == 0x80) start++;
        return new String(bytes, start, bytes.length - start, StandardCharsets.UTF_8);
    }

    private void save(String id, String pod, String component, int restart, String content) {
        db.sql("""
                INSERT INTO execution_pod_log(execution_id,pod_name,restart,component,content)
                VALUES (?,?,?,?,?)
                ON CONFLICT (execution_id,pod_name,restart) DO UPDATE
                SET content=excluded.content,updated_at=clock_timestamp()
                WHERE execution_pod_log.content IS DISTINCT FROM excluded.content
                """).params(id, pod, restart, component, tail(content)).update();
    }
}
