package com.tapdata.server.api;

import com.tapdata.server.service.ExecutionMonitor;
import com.tapdata.server.service.AlertDelivery;
import java.net.http.*;
import tools.jackson.databind.ObjectMapper;
import static org.mockito.Mockito.*;
import java.nio.file.*;
import java.sql.DriverManager;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import static org.junit.jupiter.api.Assertions.*;

class MonitoringTest {
    @Test
    @EnabledIfEnvironmentVariable(named="TAPDATA_TEST_POSTGRES",matches="true")
    void migrationSamplingAndAlertLifecycle() throws Exception {
        try (var connection=DriverManager.getConnection("jdbc:postgresql://127.0.0.1:5432/tapdata",
                System.getenv().getOrDefault("DB_USERNAME","tapdata"),System.getenv("DB_PASSWORD"))) {
            connection.setAutoCommit(false);
            try (var sql=connection.createStatement()) {
                String schema="test_"+UUID.randomUUID().toString().replace("-","");
                sql.execute("CREATE SCHEMA "+schema);
                sql.execute("SET LOCAL search_path TO "+schema);
                try (var paths=Files.list(Path.of("src/main/resources/db/migration"))) {
                    var migrations=new TreeMap<Integer,Path>();
                    paths.filter(p->p.getFileName().toString().matches("V[0-9]+__.*[.]sql"))
                            .forEach(p->migrations.put(Integer.parseInt(p.getFileName().toString().split("__")[0].substring(1)),p));
                    for (var file:migrations.values()) sql.execute(Files.readString(file));
                }
                var db=JdbcClient.create(new SingleConnectionDataSource(connection,true));
                var api=new MonitoringController(db,"");
                var monitor=new ExecutionMonitor(db);
                sql.execute("""
                    INSERT INTO flow(id,name,graph_definition) VALUES ('f','test','{}');
                    INSERT INTO flow_version(id,flow_id,revision,name,graph_definition,spec_hash)
                    VALUES ('v','f',1,'test','{}','x');
                    INSERT INTO execution(id,flow_id,version_id,state,queued_at)
                    VALUES ('x','f','v','QUEUED',now()-interval '6 minutes')
                    """);
                monitor.sample();
                var queue=api.alerts("pending").getFirst();
                assertEquals("QUEUE",queue.get("code"));
                assertEquals("x",queue.get("executionId"));
                api.acknowledge((Long)queue.get("id"));
                monitor.sample();
                assertEquals(1,api.alerts("ack").size());
                assertTrue(api.alerts("pending").isEmpty());
                sql.execute("""
                    UPDATE execution SET state='RUNNING',streaming=true,phase='RUNNING',
                        running_since=now()-interval '5 minutes',
                        detail='{"metrics":{"a":{"role":"数据源","outputs":23}}}'
                    """);
                monitor.sample();
                monitor.sample();
                assertEquals(1,api.history("x").size());
                assertEquals(23L,api.history("x").getFirst().get("inputs"));
                assertEquals(1,api.alerts("resolved").size());
                assertEquals(1,api.alerts("pending").size());
                assertEquals("CHECKPOINT",api.alerts("pending").getFirst().get("code"));
                sql.execute("UPDATE execution SET checkpoint_at=now(),resources='{\"idleSeconds\":90}'");
                monitor.sample();
                assertEquals("IDLE",api.alerts("pending").getFirst().get("code"));
                sql.execute("UPDATE execution SET input_at=now(),checkpoint_at=NULL");
                monitor.sample();
                assertEquals("CHECKPOINT",api.alerts("pending").getFirst().get("code"));
                sql.execute("UPDATE execution SET state='FAILED',finished_at=now()");
                var failure=api.alerts("pending").getFirst();
                assertEquals("FAILED",failure.get("code"));
                assertEquals(4,api.alerts("resolved").size());
                assertEquals(1L,((Map<?,?>)api.overview().get("totals")).get("critical"));
                class TestDelivery extends AlertDelivery {
                    TestDelivery() { super(db,new ObjectMapper(),"https://example.invalid/alerts"); }
                    void attempt(HttpClient client) { deliver(client); }
                }
                var delivery=new TestDelivery();
                var client=mock(HttpClient.class);
                HttpResponse<Void> response=mock(HttpResponse.class);
                when(client.send(any(HttpRequest.class),org.mockito.ArgumentMatchers.<HttpResponse.BodyHandler<Void>>any()))
                        .thenReturn(response);
                when(response.statusCode()).thenReturn(503,204);
                delivery.attempt(client);
                delivery.attempt(client);
                assertEquals(1,api.alerts("pending").getFirst().get("attempts"));
                sql.execute("UPDATE execution_alert SET next_attempt=now() WHERE code='FAILED'");
                delivery.attempt(client);
                assertNotNull(api.alerts("pending").getFirst().get("deliveredAt"));
                api.acknowledge((Long)failure.get("id"));
                assertTrue(db.sql("SELECT acknowledged FROM execution").query(Boolean.class).single());
            } finally {
                connection.rollback();
            }
        }
    }
}
