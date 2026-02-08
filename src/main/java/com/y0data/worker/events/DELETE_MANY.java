package com.y0data.worker.events;

import com.y0data.worker.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.*;

@Component
public class DELETE_MANY {

    private static final Logger log = LoggerFactory.getLogger(DELETE_MANY.class);

    @Value("${data.directory:./y0data-storage}")
    private String BASE_PATH;

    public Map<String, Object> handle(Map<String, Object> message) {
        try {
            // Validate connection authentication
            String connectionId = (String) message.get("connectionId");
            SessionManager.SessionValidation validation = SessionManager.validateConnection(connectionId);
            if (!validation.isValid()) {
                return ResponseUtils.createErrorResponse(validation.getErrorMessage());
            }
            SessionManager.Session session = validation.getSession();
            String databaseId = session.databaseId;

            Map<String, Object> data = (Map<String, Object>) message.get("data");
            if (data == null) {
                data = new HashMap<>();
            }

            String collectionName = (String) data.get("collectionName");
            Map<String, Object> filter = (Map<String, Object>) data.get("filter");

            log.info("Deleting many documents in collection: {} with filter: {}", collectionName, filter);

            // Check if database exists
            File databaseFolder = new File(BASE_PATH, databaseId);
            if (!databaseFolder.exists()) {
                return ResponseUtils.createErrorResponse("Database does not exist");
            }

            File collectionsFolder = new File(databaseFolder, "Collections");
            File collectionFile = new File(collectionsFolder, collectionName + ".bin");

            if (!collectionFile.exists()) {
                return ResponseUtils.createSuccessResponse("Collection does not exist", Map.of(
                        "deletedCount", 0
                ));
            }

            // Collection-level write lock
            String lockKey = collectionFile.getAbsolutePath();
            LockManager.acquireWriteLock(lockKey);

            try {
                // Replay WAL if exists
                WALManager.replayWAL(collectionFile);

                // Load index
                Map<String, Long> index = IndexManager.loadIndex(collectionFile);

                // Find all matching documents
                Set<Long> matchedOffsets = new HashSet<>();
                Set<String> matchedIds = new HashSet<>();

                try (RandomAccessFile raf = new RandomAccessFile(collectionFile, "r")) {
                    long fileLength = raf.length();

                    while (raf.getFilePointer() < fileLength) {
                        long docStartOffset = raf.getFilePointer();

                        // Read document ID
                        byte[] docIdLenBytes = new byte[4];
                        int read = raf.read(docIdLenBytes);
                        if (read != 4) {
                            break;
                        }

                        int docIdLen = BSONUtils.bytesToInt(docIdLenBytes, 0);
                        if (docIdLen < 0 || docIdLen > 1024) {
                            break;
                        }

                        byte[] docIdBytes = new byte[docIdLen];
                        raf.readFully(docIdBytes);
                        String docId = new String(docIdBytes, "UTF-8");

                        // Read BSON
                        byte[] bsonLenBytes = new byte[4];
                        raf.readFully(bsonLenBytes);
                        int bsonLen = BSONUtils.bytesToInt(bsonLenBytes, 0);

                        long remain = fileLength - raf.getFilePointer();
                        if (bsonLen < 0 || remain < bsonLen) {
                            break;
                        }

                        byte[] bsonData = new byte[bsonLen];
                        raf.readFully(bsonData);

                        // Check if matches filter
                        if (BSONUtils.matchesFilterWithOperators(bsonData, docId, filter)) {
                            matchedOffsets.add(docStartOffset);
                            matchedIds.add(docId);
                        }
                    }
                }

                if (matchedOffsets.isEmpty()) {
                    LockManager.releaseWriteLock(lockKey);
                    return ResponseUtils.createSuccessResponse("No matching documents found", Map.of(
                            "deletedCount", 0
                    ));
                }

                log.info("Found {} matching documents to delete", matchedOffsets.size());

                // Rebuild file excluding matched documents
                File tempFile = new File(collectionFile.getParent(), collectionName + ".tmp");
                Map<String, Long> newIndex = new HashMap<>();

                try (RandomAccessFile sourceRaf = new RandomAccessFile(collectionFile, "r"); RandomAccessFile destRaf = new RandomAccessFile(tempFile, "rw")) {

                    long fileLength = sourceRaf.length();
                    long newOffset = 0;

                    while (sourceRaf.getFilePointer() < fileLength) {
                        long currentOffset = sourceRaf.getFilePointer();

                        // Read document
                        byte[] docIdLenBytes = new byte[4];
                        int read = sourceRaf.read(docIdLenBytes);
                        if (read != 4) {
                            break;
                        }

                        int docIdLen = BSONUtils.bytesToInt(docIdLenBytes, 0);
                        if (docIdLen < 0 || docIdLen > 1024) {
                            break;
                        }

                        byte[] docIdBytes = new byte[docIdLen];
                        sourceRaf.readFully(docIdBytes);
                        String docId = new String(docIdBytes, "UTF-8");

                        byte[] bsonLenBytes = new byte[4];
                        sourceRaf.readFully(bsonLenBytes);
                        int bsonLen = BSONUtils.bytesToInt(bsonLenBytes, 0);

                        long remain = fileLength - sourceRaf.getFilePointer();
                        if (bsonLen < 0 || remain < bsonLen) {
                            break;
                        }

                        byte[] bsonData = new byte[bsonLen];
                        sourceRaf.readFully(bsonData);

                        // Skip if this document should be deleted
                        if (matchedOffsets.contains(currentOffset)) {
                            continue;
                        }

                        // Copy document to temp file
                        destRaf.write(docIdLenBytes);
                        destRaf.write(docIdBytes);
                        destRaf.write(bsonLenBytes);
                        destRaf.write(bsonData);

                        newIndex.put(docId, newOffset);
                        newOffset += 4 + docIdLen + 4 + bsonLen;
                    }
                }

                // Replace original file
                Files.delete(collectionFile.toPath());
                Files.move(tempFile.toPath(), collectionFile.toPath(), StandardCopyOption.ATOMIC_MOVE);

                // Save new index
                IndexManager.saveIndex(IndexManager.getIndexFile(collectionFile), newIndex);

                // Log to WAL for each deletion
                for (String deletedId : matchedIds) {
                    WALManager.logOperation(collectionFile,
                            new WALManager.WALEntry(WALManager.Operation.DELETE, deletedId, 0, 0));
                }

                // Clear WAL
                WALManager.clearWAL(collectionFile);

                log.info("Deleted {} documents", matchedIds.size());

                return ResponseUtils.createSuccessResponse("Documents deleted", Map.of(
                        "deletedCount", matchedIds.size()
                ));

            } finally {
                LockManager.releaseWriteLock(lockKey);
            }

        } catch (Exception e) {
            log.error("Error deleting documents: {}", e.getMessage());
            return ResponseUtils.createErrorResponse(e.getMessage());
        }
    }
}
