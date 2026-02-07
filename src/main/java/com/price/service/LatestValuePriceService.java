package com.price.service;

import com.price.model.PriceEntry;
import com.price.model.PriceRecord;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Public service interface for latest-value price operations.
 * Implementations should ensure that consumers never see partial batch data.
 */
public interface LatestValuePriceService {

    void startBatch(String batchId, Instant asOf, int totalChunks);

    void uploadChunk(String batchId, int chunkIndex, List<PriceRecord> records);

    void commitBatch(String batchId);

    void cancelBatch(String batchId);

    Optional<PriceEntry> getLatest(String id);

    /**
     * Return a view of the committed snapshot. Implementations may return an immutable view.
     * This method is primarily provided for testing and diagnostics.
     */
    Map<String, PriceEntry> snapshot();
}
