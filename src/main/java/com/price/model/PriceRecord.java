package com.price.model;

import java.util.Objects;

/**
 * Simple model representing a record uploaded by producers
 */
public final class PriceRecord {
    private final String id;
    private final Object payload;

    public PriceRecord(String id, Object payload) {
        this.id = Objects.requireNonNull(id, "id");
        this.payload = payload; // payload may be null depending on producer semantics
    }

    public String getId() { return id; }
    public Object getPayload() { return payload; }

    @Override
    public String toString() {
        return "PriceRecord{id=" + id + ", payload=" + payload + "}";
    }
}

