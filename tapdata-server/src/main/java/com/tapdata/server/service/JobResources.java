package com.tapdata.server.service;

import tools.jackson.databind.ObjectMapper;

public record JobResources(int jobMemory, int jobCpu, int taskCpu, int slots, int replicas,
                           int parallelism, int startupSeconds, int queueSeconds, int idleSeconds) {
    private static final ObjectMapper JSON = new ObjectMapper();
    public static final JobResources DEFAULT = new JobResources(384,1000,1000,1,1,1,300,300,0);

    public JobResources {
        if (jobMemory < 384 || jobMemory > 768 || jobMemory%32!=0
                || jobCpu<250 || jobCpu>2000 || taskCpu<250 || taskCpu>2000
                || slots<1 || slots>4 || replicas<1 || replicas>4
                || parallelism<1 || parallelism>slots*replicas || parallelism>8
                || replicas!=(parallelism+slots-1)/slots
                || startupSeconds<30 || startupSeconds>3600 || queueSeconds<30 || queueSeconds>86400
                || idleSeconds!=0 && (idleSeconds<90 || idleSeconds>86400))
            throw new IllegalArgumentException("请检查资源范围、并行度和告警阈值");
    }

    public static JobResources parse(String value) {
        return value==null || value.equals("{}") ? DEFAULT : JSON.readValue(value,JobResources.class);
    }

    public String json() { return JSON.writeValueAsString(this); }
}
