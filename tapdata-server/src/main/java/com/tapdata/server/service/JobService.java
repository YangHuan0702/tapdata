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
    @Value("${kubernetes.service-account}") private String serviceAccount;

    @Value("${kubernetes.job-manager-memory:384m}") private String jobMemory = "384m";
    @Value("${kubernetes.task-manager-memory:256m}") private String taskMemory = "256m";

    @Value("${kubernetes.startup-timeout-seconds:300}") private int startupTimeout = 300;

    public int defaultTaskMemory() {
        return Integer.parseInt(taskMemory.replaceFirst("(?i)m(ib)?$", ""));
    }

    public JobResources profile(String json) {
        if (json != null && !"{}".equals(json)) return JobResources.parse(json);
        return new JobResources(Integer.parseInt(jobMemory.replaceFirst("(?i)m(ib)?$", "")),
                1000,1000,1,1,1,startupTimeout,300,0);
    }

    @Value("${kubernetes.web-ui-retention-minutes:5}") private int retentionMinutes = 5;

    int retentionMinutes() {
        return Math.max(0, retentionMinutes);
    }

    @Value("${kubernetes.checkpoint-dir:}") private String checkpointDir = "";

    public void checkTarget() {
        URI target = URI.create(master);
        URI configured = URI.create(client.getMasterUrl().toString());
        if (!"https".equals(target.getScheme()) || !target.getAuthority().equalsIgnoreCase(configured.getAuthority())
                || !target.getScheme().equals(configured.getScheme())) {
            throw new IllegalStateException("kubeconfig 当前集群与 kubernetes.master-url 不一致，请配置远端 Flink Operator 集群");
        }
    }

    FlinkDeployment deployment(String name, String flow, String version, String execution) {
        return deployment(name, flow, version, execution, false, taskMemory);
    }

    FlinkDeployment deployment(String name, String flow, String version, String execution,
                               boolean streaming, String memory) {
        return deployment(name,flow,version,execution,streaming,memory,profile(null));
    }

    FlinkDeployment deployment(String name, String flow, String version, String execution,
                               boolean streaming, String memory, JobResources resources) {
        var args = new java.util.ArrayList<>(List.of("--flow-id", flow, "--version-id", version, "--execution-id", execution));
        if (streaming) args.addAll(List.of("--mode","STREAMING"));
        if (resources.parallelism()>1) args.addAll(List.of("--parallelism",String.valueOf(resources.parallelism())));
        var job = Map.of("jarURI", jarUri, "entryClass", entryClass,
                "args", args,
                "parallelism", resources.parallelism(), "upgradeMode", "stateless");
        Map<String, Object> spec = Map.of("image", image, "imagePullPolicy", "Always",
                "flinkVersion", "v1_20", "serviceAccount", serviceAccount,
                "flinkConfiguration", Map.ofEntries(
                        // Allow the dispatcher to collect final logs and expire the REST UI first.
                        Map.entry("kubernetes.operator.jm-deployment.shutdown-ttl", (retentionMinutes() + 1L) + " min"),
                        Map.entry("restart-strategy.type", "none"),
                        Map.entry("jobmanager.memory.jvm-metaspace.size", "128m"),
                        Map.entry("jobmanager.memory.heap.size", (resources.jobMemory()-256)+"m"),
                        Map.entry("jobmanager.memory.off-heap.size", "64m"),
                        Map.entry("jobmanager.memory.jvm-overhead.min", "64m"),
                        // At 256 MiB, leave 40 MiB for task heap after JVM and Flink reservations.
                        Map.entry("taskmanager.memory.jvm-metaspace.size", "96m"),
                        Map.entry("taskmanager.memory.jvm-overhead.min", "48m"),
                        Map.entry("taskmanager.memory.framework.heap.size", "32m"),
                        Map.entry("taskmanager.memory.framework.off-heap.size", "16m"),
                        Map.entry("taskmanager.memory.network.min", "16m"),
                        Map.entry("taskmanager.memory.managed.size", "8m"),
                        Map.entry("taskmanager.numberOfTaskSlots", Integer.toString(resources.slots()))),
                "jobManager", Map.of("resource", Map.of("memory", resources.jobMemory()+"m", "cpu", resources.jobCpu()/1000.0)),
                "taskManager", Map.of("resource", Map.of("memory", memory, "cpu", resources.taskCpu()/1000.0), "replicas", resources.replicas()),
                "job", job);
        if (streaming) {
            var config = new java.util.HashMap<String,String>();
            ((Map<?,?>)spec.get("flinkConfiguration")).forEach((k,v) -> config.put(k.toString(),v.toString()));
            config.put("restart-strategy.type","fixed-delay");
            config.put("restart-strategy.fixed-delay.attempts","3");
            config.put("restart-strategy.fixed-delay.delay","10 s");
            if (!checkpointDir.isBlank()) {
                config.put("state.checkpoints.dir", checkpointDir + "/" + execution);
                config.put("execution.checkpointing.storage","filesystem");
            }
            spec = new java.util.HashMap<>(spec);
            spec.put("flinkConfiguration",config);
        }
        var resource = new FlinkDeployment();
        resource.setMetadata(new ObjectMetaBuilder().withName(name).withNamespace(namespace)
                .addToLabels("tapdata-execution", execution).build());
        resource.setSpec(spec);
        return resource;
    }

    public void submit(String name, String flow, String version, String execution) {
        submit(name, flow, version, execution, false, defaultTaskMemory(), profile(null));
    }

    public void submit(String name, String flow, String version, String execution, boolean streaming, int memory, JobResources resources) {
        checkTarget();
        var resource = deployment(name, flow, version, execution, streaming, memory+"m",resources);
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
