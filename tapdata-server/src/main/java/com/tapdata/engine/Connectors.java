package com.tapdata.engine;

import java.util.*;

public final class Connectors {
    private Connectors() {}
    private static final Map<String,Connector> ALL = index(ServiceLoader.load(Connector.class,Connector.class.getClassLoader()));

    static Map<String,Connector> index(Iterable<Connector> providers) {
        Map<String,Connector> result = new TreeMap<>();
        for (Connector provider : providers) {
            var info = provider.info();
            if (!info.kind().matches("[a-z][a-z0-9_-]{0,19}") || info.name().isBlank()
                    || Set.of("filter","transform","constructor","prototype").contains(info.kind())
                    || info.location()==null || info.parallelSource() && !info.streamSource()
                    || info.cursor() && (!info.incremental() || !info.streamSource())
                    || info.port()<0 || info.port()>65535 || result.putIfAbsent(info.kind(),provider)!=null)
                throw new IllegalStateException("连接器标识重复或定义无效 "+info.kind());
        }
        if (result.isEmpty()) throw new IllegalStateException("未加载连接器，请检查 SPI 配置");
        return Map.copyOf(result);
    }

    public static Connector get(String kind) {
        var provider = ALL.get(kind);
        if (provider==null) throw new IllegalArgumentException("未安装连接器 "+kind);
        return provider;
    }

    public static List<Connector.Info> catalog() {
        return ALL.values().stream().map(Connector::info).sorted(Comparator.comparing(Connector.Info::kind)).toList();
    }
}
