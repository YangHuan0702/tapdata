package com.tapdata.run.repository;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;

public final class FlowRepository {
    private final ObjectMapper objectMapper;
    private final String url;
    private final String username;
    private final String password;

    public FlowRepository(ObjectMapper objectMapper, String url, String username, String password) {
        this.objectMapper = objectMapper;
        this.url = url;
        this.username = username;
        this.password = password;
    }

    public JsonNode loadGraph(String flowId) throws Exception {
        try (Connection connection = DriverManager.getConnection(url, username, password);
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT graph_definition::text FROM flow WHERE id=? AND NOT archived")) {
            statement.setString(1, flowId);
            try (var result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new IllegalArgumentException("流程不存在或已归档: " + flowId);
                }
                return objectMapper.readTree(result.getString(1));
            }
        }
    }
}
