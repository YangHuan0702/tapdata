package com.tapdata.server.service;

import com.sun.net.httpserver.HttpServer;
import com.tapdata.engine.LogSanitizer;
import io.fabric8.kubernetes.client.ConfigBuilder;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class FlinkLogCollectorTest {
    @Test
    void truncatesAtUtf8Boundary() {
        var tail = FlinkLogCollector.tail("界".repeat(30000));
        assertEquals("界".repeat(65536 / 3), tail);
    }

    @Test
    void masksCredentialsAndKeepsStackFrames() {
        String raw = "jdbc:postgresql://user:pw@db/t?password=abc&x=1\n" +
                "Authorization: Bearer abc\n{\"token\":\"abc def\"}\n  at foo.Bar";
        String safe = LogSanitizer.clean(raw);
        assertFalse(safe.contains("abc"));
        assertFalse(safe.contains("user:pw"));
        assertTrue(safe.contains("at foo.Bar"));
    }

    @Test
    void collectsCurrentAndPreviousLogsWithoutRunnerDatabaseAccess() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var requests = new CopyOnWriteArrayList<String>();
        String pod = """
                {"kind":"Pod","apiVersion":"v1","metadata":{"name":"tapdata-x-jm","namespace":"ns",
                "labels":{"app":"tapdata-x","component":"jobmanager"}},"status":{"phase":"Running",
                "conditions":[{"type":"Ready","status":"True"}],"containerStatuses":[
                {"name":"flink-main-container","restartCount":1,"state":{"running":{}}}]}}
                """;
        server.createContext("/", exchange -> {
            var uri = exchange.getRequestURI();
            requests.add(uri.toString());
            boolean log = uri.getPath().endsWith("/log");
            String body = log ? (uri.getQuery().contains("previous=true") ? "old" : "DB_PASSWORD=abc") :
                    uri.getPath().endsWith("/pods") ?
                    "{\"kind\":\"PodList\",\"apiVersion\":\"v1\",\"items\":[" + pod + "]}" : pod;
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", log ? "text/plain" : "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        var config = new ConfigBuilder().withMasterUrl("http://127.0.0.1:" + server.getAddress().getPort()).build();
        try (var client = new KubernetesClientBuilder().withConfig(config).build()) {
            var db = mock(JdbcClient.class);
            var statement = mock(JdbcClient.StatementSpec.class, RETURNS_SELF);
            when(db.sql(anyString())).thenReturn(statement);
            var collector = new FlinkLogCollector(client, db, "ns");
            collector.collect(new OperatorDispatcher.Job("x", "f", "v", "RUNNING", "tapdata-x", false, 256,"{}"));
            assertTrue(requests.stream().anyMatch(r -> r.contains("labelSelector=app%3Dtapdata-x")), requests.toString());
            verify(statement).params("x", "tapdata-x-jm", 0, "jobmanager", "old");
            verify(statement).params("x", "tapdata-x-jm", 1, "jobmanager", "DB_PASSWORD=***");
            verify(statement, times(2)).update();
        } finally {
            server.stop(0);
        }
    }
}
