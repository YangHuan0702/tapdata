package com.tapdata.server.service;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.nio.charset.StandardCharsets;
import java.io.Serializable;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import org.junit.jupiter.api.Test;

class WorkerTargetBindingTest {
    @Test
    void bindsSerializableValueAsTextForTextColumn() throws SQLException {
        PreparedStatement statement = mock(PreparedStatement.class);
        Object sourceValue = new SerializableText("payload text");

        Worker.bindTargetValue(statement, 1, Types.VARCHAR, sourceValue, "payload");

        verify(statement).setString(1, "payload text");
    }

    @Test
    void bindsBytesOnlyToBinaryColumn() throws SQLException {
        PreparedStatement statement = mock(PreparedStatement.class);
        byte[] bytes = { (byte) 0xac, (byte) 0xed, 0, 5 };

        Worker.bindTargetValue(statement, 1, Types.BLOB, bytes, "payload");

        verify(statement).setBytes(1, bytes);
        assertThrows(SQLException.class,
                () -> Worker.bindTargetValue(statement, 2, Types.VARCHAR, bytes, "payload"));
    }

    @Test
    void bindsUtf8BytesAsTextForTextColumn() throws SQLException {
        PreparedStatement statement = mock(PreparedStatement.class);
        byte[] bytes = "文本".getBytes(StandardCharsets.UTF_8);

        Worker.bindTargetValue(statement, 1, Types.VARCHAR, bytes, "payload");

        verify(statement).setString(1, "文本");
    }

    private record SerializableText(String value) implements Serializable {
        @Override public String toString() { return value; }
    }
}
