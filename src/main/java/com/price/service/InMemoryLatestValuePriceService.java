package com.price.service;

import com.price.internal.BatchState;
import com.price.model.PriceEntry;
import com.price.model.PriceRecord;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * In-memory implementation of {@link LatestValuePriceService}.
 */
public class InMemoryLatestValuePriceService implements LatestValuePriceService {

    /**
     * Immutable committed snapshot of latest prices by instrument id.
     * Stored in an AtomicReference to enable lock-free, atomic snapshot swaps.
     */
    private final AtomicReference<Map<String, PriceEntry>> committedSnapshot =
            new AtomicReference<>(Collections.emptyMap());

    /**
     * Staging area for in-progress batches awaiting commitment.
     */
    private final ConcurrentMap<String, BatchState> staging = new ConcurrentHashMap<>();

    /**
     * Mutex lock serializing batch lifecycle operations and snapshot reads.
     */
    private final Object commitLock = new Object();

    /**
     * Initialize a new batch for price uploads.
     *
     * @param batchId unique identifier for this batch (required, non-null)
     * @param asOf timestamp for all prices in this batch; used for last-value semantics (required, non-null)
     * @param totalChunks expected number of chunks for this batch (>= 1)
     *
     * @throws IllegalArgumentException if batchId or asOf is null, or totalChunks <= 0
     * @throws IllegalStateException if batch with same batchId is already active
     */
    @Override
    public void startBatch(String batchId, Instant asOf, int totalChunks) {
        // Validate inputs
        requireNonNull(batchId, "batchId");
        requireNonNull(asOf, "asOf");
        if (totalChunks <= 0) throw new IllegalArgumentException("totalChunks must be >= 1");

        // Create new batch state with metadata
        BatchState state = new BatchState(batchId, asOf, totalChunks);

        // Atomic attempt to insert new batch. putIfAbsent returns:
        // - null if insertion succeeded (batch did not exist)
        // - non-null if batch already exists
        BatchState prev = staging.putIfAbsent(batchId, state);

        if (prev != null && !prev.isCancelled() && !prev.isCommitted()) {
            // Batch exists and is still active → error
            throw new IllegalStateException("Batch already started: " + batchId);
        }

        // If previous batch existed but was cancelled/committed, allow restart
        // by replacing the old entry with the new one
        if (prev != null && (prev.isCancelled() || prev.isCommitted())) {
            staging.replace(batchId, prev, state);
        }
    }

    /**
     * Upload a chunk of price records to an active batch.
     *
     * @param batchId batch identifier (must match an active batch)
     * @param chunkIndex zero-based chunk index (0 to totalChunks-1)
     * @param records list of price records in this chunk (non-null, may be empty)
     *
     * @throws IllegalArgumentException if batchId or records is null, or chunkIndex out of range
     * @throws IllegalStateException if batch not started, cancelled, or already committed
     */
    @Override
    public void uploadChunk(String batchId, int chunkIndex, List<PriceRecord> records) {
        // Validate inputs
        requireNonNull(batchId, "batchId");
        requireNonNull(records, "records");

        // Hold commitLock to prevent uploads during snapshot swap
        // This ensures that when commit() swaps the snapshot, all staged chunks are stable
        synchronized (commitLock) {
            // Look up the batch being uploaded to
            BatchState state = staging.get(batchId);

            // Fail fast: batch must exist (must have called startBatch first)
            if (state == null) throw new IllegalStateException("Batch not started: " + batchId);

            // Fail fast: batch must not be cancelled
            if (state.isCancelled()) throw new IllegalStateException("Batch cancelled: " + batchId);

            // Fail fast: batch must not be already committed
            if (state.isCommitted()) throw new IllegalStateException("Batch already committed: " + batchId);

            // Store/overwrite chunk at the specified index (idempotent)
            state.putChunk(chunkIndex, records);
        }
    }

    /**
     * Atomically apply all chunks of a batch to the committed snapshot.
     *
     * @param batchId batch identifier
     *
     * @throws IllegalArgumentException if batchId is null
     * @throws IllegalStateException if batch not found, cancelled, already committed, or incomplete
     */
    @Override
    public void commitBatch(String batchId) {
        // Validate input
        requireNonNull(batchId, "batchId");

        // Early checks (outside lock) for fast fail on obvious errors
        BatchState state = staging.get(batchId);
        if (state == null) throw new IllegalStateException("Batch not found: " + batchId);
        if (state.isCancelled()) throw new IllegalStateException("Batch cancelled: " + batchId);

        // Hold commitLock during the critical section
        // This prevents concurrent uploads, reads, and other commits
        synchronized (commitLock) {
            // Double-check (in case batch state changed after our initial checks)
            if (state.isCommitted()) throw new IllegalStateException("Batch already committed: " + batchId);

            // Validate all expected chunks have been uploaded
            if (!state.isComplete()) throw new IllegalStateException("Batch incomplete: " + batchId);

            // ===== MERGE LOGIC: Delta into Snapshot =====

            // Step 1: Aggregate all chunks in this batch into a map
            // of latest prices per instrument id (batch-internal last-value logic)
            Map<String, PriceEntry> delta = state.aggregateToLatest();

            // Step 2: Get the current committed snapshot (immutable copy reference)
            Map<String, PriceEntry> base = committedSnapshot.get();

            // Step 3: Create new snapshot by copying current snapshot
            // (HashMap is mutable; we'll build the new state here)
            Map<String, PriceEntry> next = new HashMap<>(base);

            // Step 4: Merge batch delta into snapshot using last-value semantics
            // For each instrument in the batch:
            for (Map.Entry<String, PriceEntry> e : delta.entrySet()) {
                String id = e.getKey();
                PriceEntry incoming = e.getValue();  // Price from current batch
                PriceEntry existing = next.get(id);  // Price already in snapshot

                // Apply last-value semantics: newer asOf timestamp wins
                // Use >= to ensure later commits with same asOf overwrite earlier ones
                if (existing == null || incoming.getAsOf().compareTo(existing.getAsOf()) >= 0) {
                    next.put(id, incoming);
                }
                // else: Keep existing price (older timestamp or equal; keep current)
            }

            // ===== ATOMIC SNAPSHOT SWAP =====

            // Step 5: Atomically replace the entire snapshot
            // This is the single point where all batch data becomes visible to consumers
            // AtomicReference.set() is atomic; no partial visibility possible
            committedSnapshot.set(Collections.unmodifiableMap(next));

            // Step 6: Mark batch committed and remove from staging
            // (so future operations know this batch is no longer in progress)
            state.markCommitted();
            staging.remove(batchId);
        }
    }

    /**
     * Discard a batch without committing any of its records.
     *
     * @param batchId batch identifier
     *
     * @throws IllegalArgumentException if batchId is null
     */
    @Override
    public void cancelBatch(String batchId) {
        // Validate input
        requireNonNull(batchId, "batchId");

        // Look up the batch (may not exist if already committed or never started)
        BatchState state = staging.get(batchId);

        // Idempotent: if batch doesn't exist, cancel is a no-op
        if (state == null) return;

        // Mark batch as cancelled (prevents future operations like commit or upload)
        state.markCancelled();

        // Remove from staging (discard all staged chunks)
        staging.remove(batchId);
    }

    /**
     * Query the latest committed price for an instrument.
     *
     * @param id instrument identifier (required, non-null)
     * @return Optional containing the latest PriceEntry if present, or empty if not found
     *
     * @throws IllegalArgumentException if id is null
     */
    @Override
    public Optional<PriceEntry> getLatest(String id) {
        // Validate input
        requireNonNull(id, "id");

        // Hold commitLock to ensure consistent reads during snapshot swaps
        synchronized (commitLock) {
            // Get the current immutable snapshot
            Map<String, PriceEntry> snap = committedSnapshot.get();

            // Look up the instrument and return as Optional
            return Optional.ofNullable(snap.get(id));
        }
    }

    /**
     * Return an immutable view of all committed prices.
     *
     *
     * @return unmodifiable map of all committed prices (String id -> PriceEntry)
     */
    @Override
    public Map<String, PriceEntry> snapshot() {
        // Hold commitLock to ensure consistent reads
        synchronized (commitLock) {
            // Return the current immutable snapshot reference
            // (Already unmodifiable from Collections.unmodifiableMap in commitBatch)
            return committedSnapshot.get();
        }
    }

    /**
     * Validate that an object is non-null, throwing IllegalArgumentException if not.
     *
     * @param o object to check (may be null)
     * @param name name of the parameter (for error message)
     * @throws IllegalArgumentException if o is null
     */
    private static void requireNonNull(Object o, String name) {
        if (o == null) throw new IllegalArgumentException(name + " must not be null");
    }
}

