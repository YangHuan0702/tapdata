package com.tapdata.server.service;

import io.fabric8.kubernetes.client.KubernetesClient;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.clusterframework.TaskExecutorProcessUtils;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class JobServiceTest {
    @Test void dynamicProfileSurvivesPersistenceAndShapesOperatorRequest() {
        var jobs = configured(mock(KubernetesClient.class));
        var profile = new JobResources(448,500,750,2,2,3,180,90,120);
        assertEquals(profile,jobs.profile(profile.json()));
        var spec = new ObjectMapper().valueToTree(jobs.deployment("tapdata-x","f","v","x",true,"352m",profile).getSpec());
        assertEquals("448m",spec.at("/jobManager/resource/memory").asText());
        assertEquals(0.5,spec.at("/jobManager/resource/cpu").asDouble());
        assertEquals(0.75,spec.at("/taskManager/resource/cpu").asDouble());
        assertEquals(2,spec.at("/taskManager/replicas").asInt());
        assertEquals("2",spec.at("/flinkConfiguration/taskmanager.numberOfTaskSlots").asText());
        assertEquals(3,spec.at("/job/parallelism").asInt());
        assertEquals("3",spec.at("/job/args/9").asText());
        ReflectionTestUtils.setField(jobs,"jobMemory","416m");
        assertEquals(416,jobs.profile("{}").jobMemory());
        assertEquals(profile,jobs.profile(profile.json()));
    }

    @Test void rejectsExcessResourcesAndInvalidAlertWindows() {
        assertThrows(IllegalArgumentException.class,()->new JobResources(800,500,750,2,2,3,180,90,120));
        assertThrows(IllegalArgumentException.class,()->new JobResources(384,500,750,1,1,2,180,90,120));
        assertThrows(IllegalArgumentException.class,()->new JobResources(384,500,750,1,1,1,180,90,20));
        assertThrows(IllegalArgumentException.class,()->new AlertDelivery(null,null,"http://localhost"));
        var delivery = new AlertDelivery(null,null,"");
        delivery.notifyPending();
        delivery.stop();
    }

    @Test void streamingModePinsResourcesAndRecovery() {
        var jobs = configured(mock(KubernetesClient.class));
        var spec = new ObjectMapper().valueToTree(jobs.deployment("tapdata-x", "f", "v", "x",true,"320m").getSpec());
        assertEquals("STREAMING",spec.at("/job/args/7").asText());
        assertEquals("fixed-delay",spec.at("/flinkConfiguration/restart-strategy.type").asText());
        assertEquals("320m",spec.at("/taskManager/resource/memory").asText());
    }
    @Test
    void flinkCanAllocateTaskHeapWithinDefaultProcessLimit() {
        var spec = configured(mock(KubernetesClient.class)).deployment("tapdata-x", "f", "v", "x").getSpec();
        var config = new Configuration();
        ((java.util.Map<?, ?>) spec.get("flinkConfiguration")).forEach((key, value) ->
                config.setString(key.toString(), value.toString()));
        var task = new ObjectMapper().valueToTree(spec.get("taskManager"));
        config.setString("taskmanager.memory.process.size", task.at("/resource/memory").asText());
        var memory = TaskExecutorProcessUtils.processSpecFromConfig(config);
        assertEquals(40, memory.getTaskHeapSize().getMebiBytes());
        assertEquals(256, memory.getTotalProcessMemorySize().getMebiBytes());
    }

    @Test
    void operatorKeepsJobManagerUntilAfterBackendDeadline() {
        var jobs = configured(mock(KubernetesClient.class));
        assertEquals(5, jobs.retentionMinutes());
        var spec = new ObjectMapper().valueToTree(jobs.deployment("tapdata-x", "f", "v", "x").getSpec());
        assertEquals("6 min", spec.at("/flinkConfiguration/kubernetes.operator.jm-deployment.shutdown-ttl").asText());
        ReflectionTestUtils.setField(jobs, "retentionMinutes", -1);
        assertEquals(0, jobs.retentionMinutes());
    }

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

    private JobService configured(KubernetesClient client) {
        var jobs = new JobService(client);
        for (String key : new String[]{"namespace","image","jarUri","entryClass","serviceAccount"})
            ReflectionTestUtils.setField(jobs, key, key);
        ReflectionTestUtils.setField(jobs, "master", "https://remote:6443");
        return jobs;
    }

    @Test
    void encodingFailureNeverReachesCreate() throws Exception {
        var client = mock(KubernetesClient.class);
        var serializer = mock(io.fabric8.kubernetes.client.utils.KubernetesSerialization.class);
        when(client.getMasterUrl()).thenReturn(URI.create("https://remote:6443").toURL());
        when(client.getKubernetesSerialization()).thenReturn(serializer);
        when(serializer.asJson(any())).thenThrow(new IllegalArgumentException("cannot encode"));
        var jobs = configured(client);
        var error = assertThrows(IllegalStateException.class, () -> jobs.submit("tapdata-x", "f", "v", "x"));
        assertTrue(error.getMessage().contains("未发送"));
        verify(client, never()).resources(JobService.FlinkDeployment.class);
    }

    @Test
    void pinsVersionWithoutDatabaseSecretOrCredentials() {
        var jobs = configured(mock(KubernetesClient.class));
        var cr = jobs.deployment("tapdata-x", "f", "v", "x");
        var serializer = new io.fabric8.kubernetes.client.utils.KubernetesSerialization();
        var json = serializer.asJson(cr);
        var wire = new ObjectMapper().readTree(json);
        assertEquals("flink.apache.org/v1beta1", wire.path("apiVersion").asText());
        assertEquals("FlinkDeployment", wire.path("kind").asText());
        assertEquals("tapdata-x", wire.at("/metadata/name").asText());
        var response = serializer.unmarshal("""
                {"apiVersion":"flink.apache.org/v1beta1","kind":"FlinkDeployment","status":{"lifecycleState":"STABLE"}}
                """, JobService.FlinkDeployment.class);
        assertEquals("STABLE", response.getStatus().get("lifecycleState"));
        var spec = wire.path("spec");
        assertEquals("FlinkDeployment", cr.getKind());
        assertEquals("x", cr.getMetadata().getLabels().get("tapdata-execution"));
        assertEquals("Always", spec.path("imagePullPolicy").asText());
        assertEquals("384m", spec.at("/jobManager/resource/memory").asText());
        assertEquals("128m", spec.at("/flinkConfiguration/jobmanager.memory.heap.size").asText());
        assertEquals("64m", spec.at("/flinkConfiguration/jobmanager.memory.off-heap.size").asText());
        assertEquals("256m", spec.at("/taskManager/resource/memory").asText());
        assertEquals("1", spec.at("/flinkConfiguration/taskmanager.numberOfTaskSlots").asText());
        assertEquals(1, spec.at("/job/parallelism").asInt());
        assertFalse(json.contains("secretRef"));
        assertFalse(json.contains("DB_PASSWORD"));
        assertEquals("[\"--flow-id\",\"f\",\"--version-id\",\"v\",\"--execution-id\",\"x\"]",
                spec.at("/job/args").toString());
    }
}
