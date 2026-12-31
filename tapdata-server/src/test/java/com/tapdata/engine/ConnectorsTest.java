package com.tapdata.engine;

import java.util.List;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ConnectorsTest {
    static class Extension extends JdbcConnector {
        public Info info() { return new Info("demo","Demo",1234,false,false,false); }
        public String url(Connection c,int timeout) { return "jdbc:demo"; }
    }

    @Test void registryAcceptsThirdPartyProvidersButNeverShadowsExistingKinds() {
        var extra = new Extension();
        assertSame(extra,Connectors.index(List.of(extra)).get("demo"));
        assertFalse(extra.chunkedJdbc());
        assertThrows(IllegalStateException.class,()->Connectors.index(List.of(extra,new Extension())));
        assertThrows(IllegalStateException.class,()->Connectors.index(List.of()));
        assertThrows(IllegalArgumentException.class,()->Connectors.get("missing"));
    }

    @Test void packagedProvidersExposeCapabilities() {
        assertTrue(Connectors.get("kafka").info().parallelSource());
        assertTrue(Connectors.get("postgres").info().cursor());
        assertTrue(Connectors.get("mysql").chunkedJdbc());
        assertFalse(Connectors.get("warehouse").chunkedJdbc());
        assertTrue(Connectors.catalog().stream().map(Connector.Info::kind).toList()
                .containsAll(List.of("local","s3","mysql","postgres","mariadb","warehouse","kafka")));
    }
}
