package com.price;

import com.price.model.PriceRecord;
import com.price.service.InMemoryLatestValuePriceService;
import com.price.service.LatestValuePriceService;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

public class LatestValuePriceServiceTest {

    @Test
    public void testAtomicCommitSingleThreaded() {
        LatestValuePriceService svc = new InMemoryLatestValuePriceService();
        String batchId = "b1";
        svc.startBatch(batchId, Instant.parse("2020-01-01T00:00:00Z"), 2);

        List<PriceRecord> c0 = Arrays.asList(
                new PriceRecord("A", 100),
                new PriceRecord("B", 200)
        );
        List<PriceRecord> c1 = Arrays.asList(
                new PriceRecord("C", 300)
        );
        svc.uploadChunk(batchId, 0, c0);
        svc.uploadChunk(batchId, 1, c1);

        svc.commitBatch(batchId);

        assertEquals(3, svc.snapshot().size());
        assertTrue(svc.getLatest("A").isPresent());
        assertEquals(100, svc.getLatest("A").get().getPayload());
    }

    @Test
    public void testCancellation() {
        LatestValuePriceService svc = new InMemoryLatestValuePriceService();
        String batchId = "b2";
        svc.startBatch(batchId, Instant.now(), 1);
        svc.uploadChunk(batchId, 0, Collections.singletonList(new PriceRecord("X", 1)));
        svc.cancelBatch(batchId);
        assertThrows(IllegalStateException.class, () -> svc.commitBatch(batchId));
        assertFalse(svc.getLatest("X").isPresent());
    }

    @Test
    public void testAsOfOrdering() {
        LatestValuePriceService svc = new InMemoryLatestValuePriceService();
        svc.startBatch("old", Instant.parse("2020-01-01T00:00:00Z"), 1);
        svc.uploadChunk("old", 0, Collections.singletonList(new PriceRecord("S", 1)));
        svc.commitBatch("old");

        svc.startBatch("new", Instant.parse("2020-01-02T00:00:00Z"), 1);
        svc.uploadChunk("new", 0, Collections.singletonList(new PriceRecord("S", 2)));
        svc.commitBatch("new");

        assertEquals(2, svc.getLatest("S").get().getPayload());

        // Try to commit another batch with earlier asOf; it should not overwrite
        svc.startBatch("older", Instant.parse("2019-12-31T00:00:00Z"), 1);
        svc.uploadChunk("older", 0, Collections.singletonList(new PriceRecord("S", 0)));
        svc.commitBatch("older");

        assertEquals(2, svc.getLatest("S").get().getPayload());
    }

    @Test
    public void testConcurrentChunkUploadsAndAtomicCommit() throws Exception {
        LatestValuePriceService svc = new InMemoryLatestValuePriceService();
        String batchId = "bcon";
        int chunks = 10;
        svc.startBatch(batchId, Instant.now(), chunks);

        ExecutorService ex = Executors.newFixedThreadPool(8);
        List<Callable<Void>> tasks = new ArrayList<>();
        for (int i = 0; i < chunks; i++) {
            final int idx = i;
            tasks.add(() -> {
                List<PriceRecord> recs = new ArrayList<>();
                for (int j = 0; j < 100; j++) {
                    recs.add(new PriceRecord("id-" + idx + "-" + j, idx * 100 + j));
                }
                svc.uploadChunk(batchId, idx, recs);
                return null;
            });
        }

        ex.invokeAll(tasks);
        ex.shutdown();
        ex.awaitTermination(5, TimeUnit.SECONDS);

        svc.commitBatch(batchId);

        // Expect 1000 records uploaded
        assertEquals(1000, svc.snapshot().size());

        // spot-check a few ids
        assertTrue(svc.getLatest("id-0-0").isPresent());
        assertEquals(0, svc.getLatest("id-0-0").get().getPayload());
        assertTrue(svc.getLatest("id-9-99").isPresent());
        assertEquals(9 * 100 + 99, svc.getLatest("id-9-99").get().getPayload());
    }

    @Test
    public void testIncorrectCallOrdersResilience() {
        LatestValuePriceService svc = new InMemoryLatestValuePriceService();
        assertThrows(IllegalStateException.class, () -> svc.uploadChunk("no", 0, Collections.emptyList()));
        assertThrows(IllegalStateException.class, () -> svc.commitBatch("no"));

        svc.startBatch("b", Instant.now(), 2);
        // commit before uploading all chunks
        assertThrows(IllegalStateException.class, () -> svc.commitBatch("b"));
    }
}
