package com.tapdata.engine;

public record Connection(String id, String name, String kind, String host, Integer port,
                             String database, String username, String password, String credentialRef, String bucket, String region, String rootDirectory) {}
