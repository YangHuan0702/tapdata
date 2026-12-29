package com.tapdata.run.config;

import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

import java.io.IOException;
import java.io.InputStream;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Map;
import java.util.Properties;

public final class DatabaseConfig {
    private static final String RESOURCE = "/tapdata-run/application.yaml";
    private final String url;
    private final Properties credentials = new Properties();

    private DatabaseConfig(Map<?, ?> source, Map<String, String> env) {
        url = value(source, env, "url", "DB_URL");
        credentials.setProperty("connectTimeout", "5");
        credentials.setProperty("user", value(source, env, "username", "DB_USERNAME"));
        credentials.setProperty("password", value(source, env, "password", "DB_PASSWORD"));
    }

    public static DatabaseConfig load() {
        try (var input = DatabaseConfig.class.getResourceAsStream(RESOURCE)) {
            if (input == null) throw new IllegalStateException("缺少配置文件 " + RESOURCE);
            return parse(input, System.getenv());
        } catch (IOException e) {
            throw new IllegalStateException("无法读取 " + RESOURCE, e);
        }
    }

    static DatabaseConfig parse(InputStream input, Map<String, String> env) {
        Object config = new Yaml(new SafeConstructor(new LoaderOptions())).load(input);
        if (!(config instanceof Map<?, ?> root) || !(root.get("datasource") instanceof Map<?, ?> source)) {
            throw new IllegalStateException(RESOURCE + " 缺少 datasource");
        }
        return new DatabaseConfig(source, env);
    }

    private static String value(Map<?, ?> source, Map<String, String> env, String key, String variable) {
        Object value = env.containsKey(variable) ? env.get(variable) : source.get(key);
        if (value instanceof String text && !text.isBlank()) return text;
        throw new IllegalStateException(RESOURCE + " 缺少有效的 datasource." + key);
    }

    public Connection open() throws SQLException {
        return DriverManager.getConnection(url, credentials);
    }
}
