package com.tapdata.server.api;

import com.tapdata.server.service.JobService;
import io.fabric8.kubernetes.client.KubernetesClient;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import java.util.concurrent.TimeUnit;

/** GET-only proxy scoped to the execution's own REST service. */
@RestController
public class FlinkUiController {
    private final JdbcClient db;
    private final JobService jobs;
    private final KubernetesClient client;
    private final String namespace;

    public FlinkUiController(JdbcClient db, JobService jobs, KubernetesClient client,
                             @Value("${kubernetes.namespace}") String namespace) {
        this.db=db;
        this.jobs=jobs;
        this.client=client;
        this.namespace=namespace;
    }

    static boolean allowed(String path) {
        if (!path.matches("[a-zA-Z0-9_./-]*") || path.contains("..") || path.startsWith("/")) return false;
        return path.isEmpty() || path.equals("index.html") || path.matches("([\\w.-]+/)*[\\w.-]+[.](js|css|svg|ico|png|woff2?|ttf)")
                || path.matches("(config|overview|jobs|jobmanager|taskmanagers|datasets)(/.*)?")
                && !path.matches(".*(/cancel|/stop|/yarn-cancel|/yarn-stop|/config|/logs?|/stdout|/environment|/flamegraph|/thread-dump)(/.*)?");
    }

    @GetMapping("/api/v1/runs/{id}/flink/{*tail}")
    ResponseEntity<byte[]> get(@PathVariable String id, @PathVariable(required=false) String tail,
                               HttpServletRequest request) throws Exception {
        String path = tail == null || tail.isEmpty() ? "" : tail.substring(1);
        if (!allowed(path) || !id.matches("[a-f0-9-]{36}")) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        String name = "tapdata-"+id;
        boolean active = db.sql("""
            SELECT EXISTS(SELECT 1 FROM execution WHERE id=? AND operator_name=?
                AND (state='RUNNING' OR (state='SUCCESS' AND web_ui_until>now())))
            """).params(id,name).query(Boolean.class).single();
        if (!active) throw new ResponseStatusException(HttpStatus.GONE,"部署已释放");
        jobs.checkTarget();
        String endpoint = client.getMasterUrl().toString().replaceFirst("/+$","") + "/api/v1/namespaces/"
                + namespace + "/services/http:"+name+"-rest:rest/proxy/" + path;
        if (request.getQueryString()!=null) endpoint += "?" + request.getQueryString();
        var http = client.getHttpClient();
        var response = http.sendAsync(http.newHttpRequestBuilder().uri(endpoint)
                .timeout(10,TimeUnit.SECONDS).build(),byte[].class).get(12,TimeUnit.SECONDS);
        if (response.code()!=200) return ResponseEntity.status(response.code()).build();
        String type = path.endsWith(".js") ? "application/javascript" :
                path.endsWith(".css") ? "text/css" : path.isEmpty() || path.endsWith(".html") ? "text/html" :
                MediaTypeFactory.getMediaType(path).orElse(MediaType.APPLICATION_JSON).toString();
        byte[] body = response.body();
        if (type.equals("text/html")) {
            var utf8 = java.nio.charset.StandardCharsets.UTF_8;
            body = new String(body,utf8).replace("<base href=\"/\">","<base href=\"./\">").getBytes(utf8);
        }
        return ResponseEntity.ok().header("Content-Type",type).header("X-Content-Type-Options","nosniff")
                .cacheControl(CacheControl.noStore()).body(body);
    }
}
