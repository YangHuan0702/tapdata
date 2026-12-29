package com.tapdata.server.service;

import io.fabric8.kubernetes.client.KubernetesClient;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class JobServiceTest {
    @Test
    void rejectsOfflineContextBeforeAnyApiWrite() throws Exception {
        var client = mock(KubernetesClient.class);
        when(client.getMasterUrl()).thenReturn(URI.create("https://127.0.0.1:1").toURL());
        var jobs = new JobService(client);
        ReflectionTestUtils.setField(jobs, "master", "https://remote:6443");
        assertThrows(IllegalStateException.class, () -> jobs.submit("tapdata-x", "f", "v", "x"));
        verify(client).getMasterUrl();
        verifyNoMoreInteractions(client);
    }

    @Test
    void pinsVersionAndInjectsSecretWithoutCredentialsInArguments() {
        var jobs = new JobService(mock(KubernetesClient.class));
        for (String key : new String[]{"namespace","image","jarUri","entryClass","secret","serviceAccount"})
            ReflectionTestUtils.setField(jobs, key, key);
        var cr = jobs.deployment("tapdata-x", "f", "v", "x");
        var spec = new ObjectMapper().valueToTree(cr.getAdditionalProperties().get("spec"));
        assertEquals("FlinkDeployment", cr.getKind());
        assertEquals("x", cr.getMetadata().getLabels().get("tapdata-execution"));
        assertEquals("secret", spec.at("/podTemplate/spec/containers/0/envFrom/0/secretRef/name").asText());
        assertEquals("[\"--flow-id\",\"f\",\"--version-id\",\"v\",\"--execution-id\",\"x\"]",
                spec.at("/job/args").toString());
    }
}
