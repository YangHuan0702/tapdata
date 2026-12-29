package com.tapdata.run.config;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class DatabaseConfigTest {
    @Test
    void bundledConfigWorksWithoutEnvironmentVariables() throws Exception {
        try (var input = DatabaseConfig.class.getResourceAsStream("/tapdata-run/application.yaml")) {
            assertNotNull(input);
            assertNotNull(DatabaseConfig.parse(input, Map.of()));
        }
    }

    @Test
    void missingPasswordCanBeSuppliedByEnvironment() {
        byte[] yaml = "datasource: {url: 'jdbc:postgresql://db/tapdata', username: user}"
                .getBytes(StandardCharsets.UTF_8);
        var failure = assertThrows(IllegalStateException.class,
                () -> DatabaseConfig.parse(new ByteArrayInputStream(yaml), Map.of()));
        assertTrue(failure.getMessage().contains("datasource.password"));
        assertNotNull(DatabaseConfig.parse(new ByteArrayInputStream(yaml), Map.of("DB_PASSWORD", "test")));
    }
}
