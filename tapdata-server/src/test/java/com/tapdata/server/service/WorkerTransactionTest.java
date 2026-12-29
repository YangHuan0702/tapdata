package com.tapdata.server.service;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class WorkerTransactionTest {
    private final Connection db = mock(Connection.class);
    private final PreparedStatement statement = mock(PreparedStatement.class);

    @BeforeEach
    void prepare() throws SQLException {
        when(db.prepareStatement("insert")).thenReturn(statement);
    }

    private void write(boolean transactional) throws SQLException {
        Worker.writeBatch(db, "insert", List.of("id"), Map.of("id", Types.INTEGER),
                List.of(Map.of("id", 1), Map.of("id", 2)), transactional);
    }

    @Test
    void commitsOnceAfterEntireBatch() throws SQLException {
        write(true);
        var order = inOrder(db, statement);
        order.verify(db).setAutoCommit(false);
        order.verify(statement, times(2)).addBatch();
        order.verify(statement).executeBatch();
        order.verify(db).commit();
        verify(db, never()).rollback();
    }

    @Test
    void rollsBackFailedBatch() throws SQLException {
        when(statement.executeBatch()).thenThrow(new SQLException("batch"));
        assertThrows(SQLException.class, () -> write(true));
        verify(db).rollback();
        verify(db, never()).commit();
    }

    @Test
    void preservesOriginalFailureWhenRollbackFails() throws SQLException {
        var failure = new SQLException("commit");
        var rollback = new SQLException("rollback");
        doThrow(failure).when(db).commit();
        doThrow(rollback).when(db).rollback();
        assertSame(failure, assertThrows(SQLException.class, () -> write(true)));
        assertArrayEquals(new Throwable[]{rollback}, failure.getSuppressed());
    }

    @Test
    void skipsTransactionCallsForWarehouse() throws SQLException {
        write(false);
        verify(statement).executeBatch();
        verify(db, never()).setAutoCommit(anyBoolean());
        verify(db, never()).commit();
        verify(db, never()).rollback();
    }
}
