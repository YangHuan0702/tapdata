package com.tapdata.server.api;

import com.tapdata.engine.*;

import java.util.List;
import java.util.Map;
import com.tapdata.server.service.Worker;
import tools.jackson.databind.JsonNode;
import org.springframework.transaction.annotation.Transactional;
import java.util.UUID;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/v1/connections")
public class ConnectionController {
    public record Config(@NotBlank @Size(max=120) String name,
                         @NotNull @Pattern(regexp="[a-z][a-z0-9_-]{0,19}") String kind,
                         @Size(max=255) @Pattern(regexp="[a-zA-Z0-9.:%_-]+") String host,
                         @Min(1) @Max(65535) Integer port,
                         @Size(max=128) String database,
                         @Size(max=128) String username,
                         @Size(max=512) String password,
                         @Pattern(regexp="([A-Za-z_][A-Za-z0-9_]{0,127})?") String credentialRef, @Size(max=63) String bucket,
                         @Size(max=64) String region, @Size(max=1024) String rootDirectory) {}
    public record ConnectionView(String id, String name, String kind, String host, Integer port,
                             String database, String username, String bucket, String region, String rootDirectory) {}

    private final JdbcClient jdbc;
    private final Worker worker;
    public ConnectionController(JdbcClient jdbc, Worker worker) {
        this.jdbc = jdbc;
        this.worker = worker;
    }

    @GetMapping("/plugins")
    public List<Connector.Info> plugins() { return Connectors.catalog(); }

    @GetMapping("/checks")
    public List<Map<String,Object>> checks() {
        return jdbc.sql("SELECT id, tested_at, test_result FROM data_connection").query().listOfRows();
    }

    @PostMapping("/test")
    public JsonNode test(@Valid @RequestBody Config config) {
        return worker.call(UUID.randomUUID().toString(), Map.of("action","test","connection",normalize(config,"test")));
    }

    @PostMapping("/{id}/{action:test|metadata}")
    public JsonNode inspect(@PathVariable String id, @PathVariable String action) {
        var connection = configs().stream().filter(c -> c.id().equals(id)).findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
        var result = worker.call(UUID.randomUUID().toString(), Map.of("action",action,"connection",connection));
        if (action.equals("test")) {
            jdbc.sql("UPDATE data_connection SET tested_at=now(), test_result=? WHERE id=?")
                .params(result.path("error").asText("正常"),id).update();
        }
        return result;
    }

    @PutMapping("/{id}")
    public ConnectionView edit(@PathVariable String id, @Valid @RequestBody Config config) {
        var c = normalize(config,id);
        var count = jdbc.sql("""
            UPDATE data_connection SET name=?, host=?, port=?, database_name=?, username=?, password=COALESCE(NULLIF(?,''), password), credential_ref=?,
                bucket=?, region=?, root_directory=?, tested_at=null, test_result=null WHERE id=? AND kind=?
            """).params(c.name(),c.host(),c.port(),c.database(),c.username(),c.password(),c.credentialRef(),c.bucket(),
                         c.region(),c.rootDirectory(),id,c.kind()).update();
        if (count == 0) throw new ResponseStatusException(HttpStatus.CONFLICT,"连接已不存在或类型已改变");
        return view(c);
    }

    @DeleteMapping("/{id}")
    @Transactional
    public void delete(@PathVariable String id) {
        jdbc.sql("SELECT id FROM data_connection WHERE id=? FOR UPDATE").param(id).query(String.class).optional();
        boolean used = jdbc.sql("""
            SELECT EXISTS (SELECT 1 FROM (SELECT graph_definition FROM flow UNION ALL
               SELECT graph_definition FROM flow_version) g, jsonb_array_elements(g.graph_definition->'nodes') n
               WHERE n->'data'->>'connectionId'=?)
            """).param(id).query(Boolean.class).single();
        if (used) throw new ResponseStatusException(HttpStatus.CONFLICT,"草稿或历史版本仍在引用此连接");
        jdbc.sql("DELETE FROM data_connection WHERE id=?").param(id).update();
    }

    @GetMapping
    public List<ConnectionView> list() {
        return configs().stream().map(ConnectionController::view).toList();
    }

    public List<Connection> configs() {
        return jdbc.sql("""
                SELECT id, name, kind, host, port, database_name AS database, username, password, credential_ref, bucket, region, root_directory
                FROM data_connection ORDER BY name, id
                """).query(Connection.class).list();
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public ConnectionView create(@Valid @RequestBody Config config) {
        var connection = normalize(config, "conn_" + UUID.randomUUID());
        insert(connection);
        return view(connection);
    }

    static Connection normalize(Config config, String id) {
        Connector.Location location;
        try { location=Connectors.get(config.kind()).info().location(); }
        catch (IllegalArgumentException e) { throw new ResponseStatusException(HttpStatus.BAD_REQUEST,e.getMessage()); }
        boolean s3 = location==Connector.Location.BUCKET;
        boolean local = location==Connector.Location.LOCAL;
        boolean network = !s3 && !local;
        String database = text(config.database());
        if (network && (text(config.host()).isEmpty() || config.port() == null
                || (location!=Connector.Location.TOPIC && database.isEmpty()))) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Missing network connection settings");
        }
        if (s3 && (!text(config.bucket()).matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
                || !text(config.region()).matches("[a-z0-9-]+"))) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Bucket and region are required");
        }
        if (local && (!text(config.rootDirectory()).startsWith("/") || config.rootDirectory().indexOf(0) >= 0)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "An absolute server directory is required");
        }
        return new Connection(id, config.name().trim(), config.kind(),
                network ? config.host() : null, network ? config.port() : null, network ? database : "",
                network ? text(config.username()) : "", network ? text(config.password()) : "", network ? text(config.credentialRef()) : "",
                s3 ? text(config.bucket()) : null, s3 ? text(config.region()) : null, local ? text(config.rootDirectory()) : null);
    }

    private void insert(Connection connection) {
        jdbc.sql("""
                INSERT INTO data_connection (id, name, kind, host, port, database_name, username, password, credential_ref, bucket, region, root_directory)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """).params(connection.id(), connection.name(), connection.kind(), connection.host(), connection.port(),
                        connection.database(), connection.username(), connection.password(), connection.credentialRef(), connection.bucket(),
                        connection.region(), connection.rootDirectory()).update();
    }

    private static ConnectionView view(Connection c) {
        return new ConnectionView(c.id(), c.name(), c.kind(), c.host(), c.port(), c.database(), c.username(),
                c.bucket(), c.region(), c.rootDirectory());
    }

    private static String text(String value) {
        return value == null ? "" : value.trim();
    }
}
