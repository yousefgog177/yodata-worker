package com.y0data.worker.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Write-Ahead Log (WAL) Manager Ensures durability: all writes logged before
 * execution If crash happens, WAL is replayed on startup
 */
public class WALManager {

    private static final Logger log = LoggerFactory.getLogger(WALManager.class);
    private static final String WAL_EXTENSION = ".wal";

    public enum Operation {
        INSERT, DELETE, UPDATE
    }

    /**
     * WAL Entry format: [Operation][_id][offset][size]
     */
    public static class WALEntry {

        public Operation operation;
        public String documentId;
        public long offset;
        public int size;

        public WALEntry(Operation operation, String documentId, long offset, int size) {
            this.operation = operation;
            this.documentId = documentId;
            this.offset = offset;
            this.size = size;
        }

        @Override
        public String toString() {
            return String.format("%s\t%s\t%d\t%d", operation, documentId, offset, size);
        }

        public static WALEntry fromString(String line) {
            String[] parts = line.split("\t");
            return new WALEntry(
                    Operation.valueOf(parts[0]),
                    parts[1],
                    Long.parseLong(parts[2]),
                    Integer.parseInt(parts[3])
            );
        }
    }

    /**
     * Get WAL file for collection
     */
    public static File getWALFile(File collectionFile) {
        String walName = collectionFile.getName().replace(".bin", WAL_EXTENSION);
        return new File(collectionFile.getParent(), walName);
    }

    /**
     * ✅ Log operation to WAL (before actual write)
     */
    public static void logOperation(File collectionFile, WALEntry entry) throws IOException {
        File walFile = getWALFile(collectionFile);

        try (BufferedWriter writer = new BufferedWriter(new FileWriter(walFile, true))) {
            writer.write(entry.toString());
            writer.newLine();
        }

        log.debug("WAL: Logged {} for doc {}", entry.operation, entry.documentId);
    }

    /**
     * ✅ Clear WAL after successful commit
     */
    public static void clearWAL(File collectionFile) {
        File walFile = getWALFile(collectionFile);

        if (walFile.exists()) {
            walFile.delete();
            log.debug("WAL: Cleared {}", walFile.getName());
        }
    }

    /**
     * ✅ Replay WAL if exists (called on startup/recovery)
     */
    public static void replayWAL(File collectionFile) {
        File walFile = getWALFile(collectionFile);

        if (!walFile.exists()) {
            return; // No WAL = no recovery needed
        }

        log.warn("WAL: Found uncommitted log, replaying: {}", walFile.getName());

        try {
            List<WALEntry> entries = readWAL(walFile);

            if (entries.isEmpty()) {
                clearWAL(collectionFile);
                return;
            }

            log.info("WAL: Replaying {} operations", entries.size());

            // Recovery strategy: rebuild index from collection file
            // Since we can't trust partial writes, we rebuild from actual data
            Map<String, Long> index = IndexManager.rebuildIndex(collectionFile);
            IndexManager.saveIndex(IndexManager.getIndexFile(collectionFile), index);

            // Clear WAL after recovery
            clearWAL(collectionFile);

            log.info("WAL: Recovery complete, index rebuilt");

        } catch (Exception e) {
            log.error("WAL: Recovery failed: {}", e.getMessage(), e);
            throw new RuntimeException("WAL recovery failed", e);
        }
    }

    /**
     * Read all WAL entries
     */
    private static List<WALEntry> readWAL(File walFile) throws IOException {
        List<WALEntry> entries = new ArrayList<>();

        try (BufferedReader reader = new BufferedReader(new FileReader(walFile))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (!line.trim().isEmpty()) {
                    entries.add(WALEntry.fromString(line));
                }
            }
        }

        return entries;
    }

    /**
     * Check if WAL exists (indicates incomplete transaction)
     */
    public static boolean hasUncommittedWAL(File collectionFile) {
        File walFile = getWALFile(collectionFile);
        return walFile.exists() && walFile.length() > 0;
    }

    /**
     * ✅ Safe write with WAL 1. Log to WAL 2. Write to collection 3. Update
     * index 4. Clear WAL
     */
    public static void safeWrite(File collectionFile, String documentId,
            long offset, byte[] data) throws IOException {
        // Step 1: Log to WAL
        WALEntry entry = new WALEntry(Operation.INSERT, documentId, offset, data.length);
        logOperation(collectionFile, entry);

        // Step 2: Write happens in caller (INSERT_ONE/INSERT_MANY)
        // Step 3: Update index happens in caller
        // Step 4: Clear WAL happens after all successful
    }
}
