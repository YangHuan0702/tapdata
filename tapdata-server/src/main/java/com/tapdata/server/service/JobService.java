package com.tapdata.server.service;

import io.fabric8.kubernetes.api.model.Namespaced;
import io.fabric8.kubernetes.client.CustomResource;
import io.fabric8.kubernetes.model.annotation.Group;
import io.fabric8.kubernetes.model.annotation.Plural;
import io.fabric8.kubernetes.model.annotation.Version;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.util.List;
import java.util.Map;

@Service
@RequiredArgsConstructor
public class JobService {
    @Group("flink.apache.org")
    @Version("v1beta1")
    @Plural("flinkdeployments")
    public static class FlinkDeployment extends CustomResource<Map<String, Object>, Map<String, Object>>
            implements Namespaced {}

    private final KubernetesClient client;

    @Value("${kubernetes.master-url}") private String master;
    @Value("${kubernetes.namespace}") private String namespace;
    @Value("${kubernetes.image}") private String image;
    @Value("${kubernetes.jar-uri}") private String jarUri;
    @Value("${kubernetes.entry-class}") private String entryClass;
    @Value("${kubernetes.database-secret}") private String secret;
    @Value("${kubernetes.service-account}") private String serviceAccount;

    @Value("${kubernetes.job-manager-memory:512m}") private String jobMemory = "512m";
    @Value("${kubernetes.task-manager-memory:768m}") private String taskMemory = "768m";

    public void checkTarget() {
        URI target = URI.create(master);
        URI configured = URI.create(client.getMasterUrl().toString());
        if (!"https".equals(target.getScheme()) || !target.getAuthority().equalsIgnoreCase(configured.getAuthority())
                || !target.getScheme().equals(configured.getScheme())) {
            throw new IllegalStateException("kubeconfig 当前集群与 kubernetes.master-url 不一致，请配置远端 Flink Operator 集群");
        }
    }

    FlinkDeployment deployment(String name, String flow, String version, String execution) {
        var job = Map.of("jarURI", jarUri, "entryClass", entryClass,
                "args", List.of("--flow-id", flow, "--version-id", version, "--execution-id", execution),
                "parallelism", 1, "upgradeMode", "stateless");
        var container = Map.of("name", "flink-main-container",
                "envFrom", List.of(Map.of("secretRef", Map.of("name", secret))));
        Map<String, Object> spec = Map.of("image", image, "flinkVersion", "v1_20", "serviceAccount", serviceAccount,
                "podTemplate", Map.of("spec", Map.of("containers", List.of(container))),
                "flinkConfiguration", Map.of("restart-strategy.type", "none",
                        "jobmanager.memory.jvm-metaspace.size", "128m",
                        "jobmanager.memory.jvm-overhead.min", "64m",
                        "taskmanager.memory.jvm-metaspace.size", "128m",
                        "taskmanager.memory.jvm-overhead.min", "64m",
                        "taskmanager.memory.managed.fraction", "0.1"),
                "jobManager", Map.of("resource", Map.of("memory", jobMemory, "cpu", 1)),
                "taskManager", Map.of("resource", Map.of("memory", taskMemory, "cpu", 1), "replicas", 1),
                "job", job);
        var resource = new FlinkDeployment();
        resource.setMetadata(new ObjectMetaBuilder().withName(name).withNamespace(namespace)
                .addToLabels("tapdata-execution", execution).build());
        resource.setSpec(spec);
        return resource;
    }

    public void submit(String name, String flow, String version, String execution) {
        checkTarget();
        var resource = deployment(name, flow, version, execution);
        // Distinguish local encoding errors from uncertain transport failures before create().
        try {
            client.getKubernetesSerialization().asJson(resource);
        } catch (RuntimeException e) {
            throw new IllegalStateException("FlinkDeployment 序列化失败，创建请求未发送", e);
        }
        client.resources(FlinkDeployment.class).inNamespace(namespace).resource(resource).create();
    }

    public FlinkDeployment find(String name, String execution) {
        checkTarget();
        var resource = client.resources(FlinkDeployment.class).inNamespace(namespace).withName(name).get();
        if (resource != null && !execution.equals(resource.getMetadata().getLabels().get("tapdata-execution"))) {
            throw new IllegalStateException("FlinkDeployment 执行标识不匹配");
        }
        return resource;
    }

    public void delete(FlinkDeployment resource) {
        checkTarget();
        client.resources(FlinkDeployment.class).inNamespace(namespace).resource(resource).delete();
    }
}
