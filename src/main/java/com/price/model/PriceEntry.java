package com.price.model;

import java.time.Instant;
import java.util.Objects;

/**
 * Immutable committed price entry visible to consumers.
 */
public final class PriceEntry {
    private final Object payload;
    private final Instant asOf;
    private final String batchId;

    public PriceEntry(Object payload, Instant asOf, String batchId) {
        this.payload = payload;
        this.asOf = Objects.requireNonNull(asOf, "asOf");
        this.batchId = Objects.requireNonNull(batchId, "batchId");
    }

    public Object getPayload() { return payload; }
    public Instant getAsOf() { return asOf; }
    public String getBatchId() { return batchId; }

    @Override
    public String toString() {
        return "PriceEntry{payload="+payload+",asOf="+asOf+",batchId="+batchId+"}";
    }
}

