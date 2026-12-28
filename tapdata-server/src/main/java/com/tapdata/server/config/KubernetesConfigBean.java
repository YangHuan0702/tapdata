package com.tapdata.server.config;

import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * packageName com.tapdata.server.config
 *
 * @author huan.yang
 * @className KubernetesConfig
 * @date 2026-12-28
 */
@Configuration
public class KubernetesConfigBean {

    @Bean(destroyMethod = "close")
    public KubernetesClient kubernetesClient(@Value("${kubernetes.kubeconfig}") String kubeConfig) throws IOException {
        Config config = Config.fromKubeconfig(Files.readString(Path.of(kubeConfig)));
        return new KubernetesClientBuilder().withConfig(config).build();
    }

}
