package com.tapdata.server.api;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class FlinkUiControllerTest {
    @Test void restrictsProxyToDashboard() {
        for (String path : new String[]{"", "main.ab12.js","config","jobs/overview","jobs/abc/checkpoints"})
            assertTrue(FlinkUiController.allowed(path), path);
        for (String path : new String[]{"../other","/jobs","jobs/abc/yarn-cancel","jobmanager/config",
                "jars","jobs/abc/cancel","jobs/%2e%2e","jobmanager/logs"})
            assertFalse(FlinkUiController.allowed(path), path);
    }
}
