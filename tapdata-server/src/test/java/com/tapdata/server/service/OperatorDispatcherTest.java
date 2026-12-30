package com.tapdata.server.service;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import java.security.cert.CertificateException;
import static org.junit.jupiter.api.Assertions.*;

class OperatorDispatcherTest {
    @Test
    void failsInvalidMemoryBeforePodsExistButAllowsTransientUpgrades() {
        var status = new ObjectMapper().createObjectNode()
                .put("lifecycleState", "UPGRADING").put("jobManagerDeploymentStatus", "MISSING");
        assertFalse(OperatorDispatcher.invalidStartupConfig(status));
        status.put("error", "temporary API failure");
        assertFalse(OperatorDispatcher.invalidStartupConfig(status));
        status.put("error", "{\"message\":\"org.apache.flink.configuration.IllegalConfigurationException: TaskManager memory configuration failed\"}");
        assertTrue(OperatorDispatcher.invalidStartupConfig(status));
        status.put("jobManagerDeploymentStatus", "READY");
        assertFalse(OperatorDispatcher.invalidStartupConfig(status));
    }

    @Test
    void explainsNestedCertificateMismatch() {
        var failure = new RuntimeException(new CertificateException(
                "No subject alternative names matching IP address 192.0.2.1 found"));
        assertTrue(OperatorDispatcher.reason(failure).contains("证书 SAN"));
    }

    @Test
    void distinguishesOperatorWaitFromFlinkExecution() {
        var mapper = new ObjectMapper();
        assertTrue(OperatorDispatcher.describe(mapper.readTree("null")).contains("等待 Operator"));
        var status = mapper.readTree("""
                {"jobManagerDeploymentStatus":"READY","jobStatus":{"state":"RUNNING"},"error":"sensitive data"}
                """);
        String message = OperatorDispatcher.describe(status);
        assertTrue(message.contains("JobManager READY"));
        assertTrue(message.contains("Flink 作业 RUNNING"));
        assertFalse(message.contains("sensitive data"));
    }
}
