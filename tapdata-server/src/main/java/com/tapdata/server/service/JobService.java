package com.tapdata.server.service;

import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.base.ResourceDefinitionContext;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * packageName com.tapdata.server.service
 *
 * @author huan.yang
 * @className JobService
 * @date 2026-12-28
 */
@Service
@RequiredArgsConstructor
public class JobService {


    private final KubernetesClient kubernetesClient;

    private static final ResourceDefinitionContext FLINK_DEPLOYMENT =
            new ResourceDefinitionContext.Builder()
                    .withGroup("flink.apache.org")
                    .withVersion("v1beta1")
                    .withPlural("flinkdeployments")
                    .withKind("FlinkDeployment")
                    .withNamespaced(true)
                    .build();


    public void submit(String yaml) {
        try (var input = new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8))) {

            GenericKubernetesResource flink = kubernetesClient.genericKubernetesResources(FLINK_DEPLOYMENT)
                    .inNamespace("halosky")
                    .load(input)
                    .create();
            System.out.println(flink.toString());
        } catch (IOException ex) {
            throw new RuntimeException("提交Flink Job失败",ex);
        }
    }

}
