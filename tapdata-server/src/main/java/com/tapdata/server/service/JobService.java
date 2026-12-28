package com.tapdata.server.service;

import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.base.ResourceDefinitionContext;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;

/** Submits a FlinkDeployment whose container runs the tapdata-run base JAR. */
@Service
@RequiredArgsConstructor
public class JobService {
    private static final ResourceDefinitionContext FLINK_DEPLOYMENT =
            new ResourceDefinitionContext.Builder()
                    .withGroup("flink.apache.org")
                    .withVersion("v1beta1")
                    .withPlural("flinkdeployments")
                    .withKind("FlinkDeployment")
                    .withNamespaced(true)
                    .build();

    private final KubernetesClient kubernetesClient;

    @Value("${kubernetes.namespace:halosky}")
    private String namespace;

    @Value("${kubernetes.image:tapdata-run:latest}")
    private String image;

    @Value("${kubernetes.jar-uri:local:///opt/flink/usrlib/tapdata-run-0.1.0.jar}")
    private String jarUri;

    @Value("${kubernetes.entry-class:com.tapdata.run.application.TapdataRunApplication}")
    private String entryClass;

    @Value("${spring.datasource.url}")
    private String databaseUrl;

    @Value("${spring.datasource.username}")
    private String databaseUsername;

    @Value("${spring.datasource.password}")
    private String databasePassword;

    public String submit(String flowId) {
        String name = ("tapdata-" + flowId).toLowerCase().replaceAll("[^a-z0-9-]", "-");
        Map<String, Object> job = Map.of(
                "jarURI", jarUri,
                "entryClass", entryClass,
                "args", List.of("--flow-id", flowId,
                        "--db-url", databaseUrl,
                        "--db-username", databaseUsername,
                        "--db-password", databasePassword),
                "parallelism", 1,
                "upgradeMode", "stateless"
        );
        Map<String, Object> spec = Map.of(
                "image", image,
                "flinkVersion", "v1_20",
                "serviceAccount", "flink",
                "jobManager", Map.of("resource", Map.of("memory", "128m", "cpu", 1)),
                "taskManager", Map.of("resource", Map.of("memory", "256m", "cpu", 1), "replicas", 1),
                "job", job
        );
        GenericKubernetesResource deployment = new GenericKubernetesResource();
        deployment.setApiVersion("flink.apache.org/v1beta1");
        deployment.setKind("FlinkDeployment");
        deployment.setMetadata(new ObjectMetaBuilder().withName(name).withNamespace(namespace).build());
        deployment.setAdditionalProperty("spec", spec);
        kubernetesClient.genericKubernetesResources(FLINK_DEPLOYMENT)
                .inNamespace(namespace)
                .resource(deployment)
                .createOrReplace();
        return name;
    }
}
