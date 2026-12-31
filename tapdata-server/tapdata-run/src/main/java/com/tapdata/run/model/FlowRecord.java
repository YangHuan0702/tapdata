package com.tapdata.run.model;

import java.util.Map;

/** Null before = insert/snapshot, null after = delete. */
public class FlowRecord {
    public Map<String,Object> before;
    public Map<String,Object> after;

    public FlowRecord() {}

    public FlowRecord(Map<String,Object> before, Map<String,Object> after) {
        this.before = before;
        this.after = after;
    }
}
