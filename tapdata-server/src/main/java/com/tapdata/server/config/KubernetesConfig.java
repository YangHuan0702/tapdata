package com.tapdata.server.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;

/**
 * packageName com.tapdata.server.config
 *
 * @author huan.yang
 * @className KubernetesConfig
 * @date 2026-12-28
 */
@Configuration
public class KubernetesConfig {

    @Value("${kubernetes.master-url}")
    private String masterUrl;

    @Value("${kubernetes.kubeconfig}")
    private String kubeConfig;


}
