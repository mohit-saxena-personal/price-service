package com.price.internal;

import com.price.model.PriceEntry;
import com.price.model.PriceRecord;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Internal class managing staging for a single batch. Not part of the public API.
 */
public final class BatchState {
    private final String batchId;
    private final Instant asOf;
    private final int totalChunks;
    private final ConcurrentMap<Integer, List<PriceRecord>> chunks = new ConcurrentHashMap<>();
    private final AtomicBoolean cancelled = new AtomicBoolean(false);
    private final AtomicBoolean committed = new AtomicBoolean(false);

    public BatchState(String batchId, Instant asOf, int totalChunks) {
        this.batchId = Objects.requireNonNull(batchId);
        this.asOf = Objects.requireNonNull(asOf);
        if (totalChunks <= 0) throw new IllegalArgumentException("totalChunks must be >= 1");
        this.totalChunks = totalChunks;
    }

    public void putChunk(int index, List<PriceRecord> records) {
        if (index < 0 || index >= totalChunks) throw new IllegalArgumentException("chunkIndex out of range");
        List<PriceRecord> copy = Collections.unmodifiableList(new ArrayList<>(records));
        chunks.put(index, copy);
    }

    public boolean isComplete() { return chunks.size() == totalChunks; }
    public boolean isCancelled() { return cancelled.get(); }
    public boolean isCommitted() { return committed.get(); }
    public void markCancelled() { cancelled.set(true); }
    public void markCommitted() { committed.set(true); }

    public Map<String, PriceEntry> aggregateToLatest() {
        Map<String, PriceEntry> map = new HashMap<>();
        for (List<PriceRecord> list : chunks.values()) {
            for (PriceRecord r : list) {
                map.put(r.getId(), new PriceEntry(r.getPayload(), asOf, batchId));
            }
        }
        return map;
    }
}

