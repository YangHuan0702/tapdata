package com.tapdata.server.service;

import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.util.concurrent.*;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

@Service
public class AlertDelivery {
    private final JdbcClient db;
    private final ObjectMapper mapper;
    private final URI endpoint;
    private final ExecutorService executor = Executors.newSingleThreadExecutor();
    private final Semaphore busy = new Semaphore(1);

    public AlertDelivery(JdbcClient db,ObjectMapper mapper,@Value("${tapdata.alert-webhook:}") String url) {
        this.db=db;
        this.mapper=mapper;
        endpoint=url.isBlank()?null:URI.create(url);
        if (endpoint!=null && (!"https".equals(endpoint.getScheme()) || endpoint.getHost()==null))
            throw new IllegalArgumentException("告警回调需要 HTTPS 地址");
    }

    @PreDestroy void stop() { executor.shutdownNow(); }

    @Scheduled(fixedDelay=10000)
    public void notifyPending() {
        if (endpoint==null || !busy.tryAcquire()) return;
        executor.execute(() -> {
            try (var client=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()) {
                deliver(client);
            } finally { busy.release(); }
        });
    }

    protected void deliver(HttpClient client) {
        var items = db.sql("""
            UPDATE execution_alert SET attempts=attempts+1,
                next_attempt=CASE WHEN attempts<4 THEN now()+make_interval(secs=>60*(attempts+1)) END
            WHERE id IN (SELECT id FROM execution_alert WHERE next_attempt<=now()
                AND acknowledged_at IS NULL AND resolved_at IS NULL
                ORDER BY next_attempt LIMIT 8 FOR UPDATE SKIP LOCKED)
            RETURNING id,execution_id,code,severity,message,opened_at
            """).query().listOfRows();
        for (var item:items) {
            try {
                var request=HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(5))
                        .header("Content-Type","application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(item))).build();
                int status=client.send(request,HttpResponse.BodyHandlers.discarding()).statusCode();
                if (status/100==2)
                    db.sql("UPDATE execution_alert SET delivered_at=now(),next_attempt=NULL WHERE id=?")
                        .param(item.get("id")).update();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return;
            } catch (java.io.IOException ex) {
                // Leave the retry scheduled. Never log webhook URLs.
            }
        }
    }
}
