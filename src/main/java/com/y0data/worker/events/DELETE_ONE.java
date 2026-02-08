package com.y0data.worker.events;

import com.y0data.worker.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.RandomAccessFile;
import java.util.*;

@Component
public class DELETE_ONE {

    private static final Logger log = LoggerFactory.getLogger(DELETE_ONE.class);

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

            if (collectionName == null || collectionName.isEmpty()) {
                return ResponseUtils.createErrorResponse("collectionName is required");
            }

            log.info("Deleting one document in collection: {} with filter: {}", collectionName, filter);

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

            String lockKey = collectionFile.getAbsolutePath();
            LockManager.acquireWriteLock(lockKey);

            try {
                WALManager.replayWAL(collectionFile);
                Map<String, Long> index = IndexManager.loadIndex(collectionFile);

                String matchedDocId = null;
                long matchedOffset = -1;

                // O(1) lookup for _id filter
                if (isIdOnlyFilter(filter)) {
                    String targetId = extractSingleId(filter);
                    if (targetId != null && index.containsKey(targetId)) {
                        matchedDocId = targetId;
                        matchedOffset = index.get(targetId);
                    }
                } else {
                    // Streaming scan for other filters
                    try (RandomAccessFile raf = new RandomAccessFile(collectionFile, "r")) {
                        long fileLength = raf.length();

                        while (raf.getFilePointer() < fileLength) {
                            long docStartOffset = raf.getFilePointer();

                            byte[] docIdLenBytes = new byte[4];
                            int read = raf.read(docIdLenBytes);
                            if (read != 4) {
                                break;
                            }

                            int docIdLen = BSONUtils.bytesToInt(docIdLenBytes, 0);
                            long remain = fileLength - raf.getFilePointer();
                            if (docIdLen < 0 || remain < docIdLen + 4) {
                                break;
                            }

                            byte[] docIdBytes = new byte[docIdLen];
                            raf.readFully(docIdBytes);
                            String docId = new String(docIdBytes, "UTF-8");

                            byte[] bsonLenBytes = new byte[4];
                            raf.readFully(bsonLenBytes);
                            int bsonLen = BSONUtils.bytesToInt(bsonLenBytes, 0);

                            remain = fileLength - raf.getFilePointer();
                            if (bsonLen < 0 || remain < bsonLen) {
                                break;
                            }

                            byte[] bsonData = new byte[bsonLen];
                            raf.readFully(bsonData);

                            if (BSONUtils.matchesFilterWithOperators(bsonData, docId, filter)) {
                                matchedDocId = docId;
                                matchedOffset = docStartOffset;
                                break;
                            }
                        }
                    }
                }

                if (matchedDocId == null) {
                    return ResponseUtils.createSuccessResponse("No matching document found", Map.of(
                            "deletedCount", 0
                    ));
                }

                // Log to WAL
                WALManager.logOperation(collectionFile,
                        new WALManager.WALEntry(WALManager.Operation.DELETE, matchedDocId, matchedOffset, 0));

                // Rebuild file without the deleted document
                File tempFile = new File(collectionFile.getParent(), collectionName + ".tmp");
                Map<String, Long> newIndex = new HashMap<>();

                try (RandomAccessFile sourceRaf = new RandomAccessFile(collectionFile, "r"); RandomAccessFile destRaf = new RandomAccessFile(tempFile, "rw")) {

                    long fileLength = sourceRaf.length();
                    long newOffset = 0;

                    while (sourceRaf.getFilePointer() < fileLength) {
                        long currentOffset = sourceRaf.getFilePointer();

                        byte[] docIdLenBytes = new byte[4];
                        int read = sourceRaf.read(docIdLenBytes);
                        if (read != 4) {
                            break;
                        }

                        int docIdLen = BSONUtils.bytesToInt(docIdLenBytes, 0);
                        long remain = fileLength - sourceRaf.getFilePointer();
                        if (docIdLen < 0 || remain < docIdLen + 4) {
                            break;
                        }

                        byte[] docIdBytes = new byte[docIdLen];
                        sourceRaf.readFully(docIdBytes);
                        String docId = new String(docIdBytes, "UTF-8");

                        byte[] bsonLenBytes = new byte[4];
                        sourceRaf.readFully(bsonLenBytes);
                        int bsonLen = BSONUtils.bytesToInt(bsonLenBytes, 0);

                        remain = fileLength - sourceRaf.getFilePointer();
                        if (bsonLen < 0 || remain < bsonLen) {
                            break;
                        }

                        byte[] bsonData = new byte[bsonLen];
                        sourceRaf.readFully(bsonData);

                        if (currentOffset != matchedOffset) {
                            // Copy document (not the one being deleted)
                            destRaf.write(docIdLenBytes);
                            destRaf.write(docIdBytes);
                            destRaf.write(bsonLenBytes);
                            destRaf.write(bsonData);

                            newIndex.put(docId, newOffset);
                            newOffset += 4 + docIdLen + 4 + bsonLen;
                        }
                    }
                }

                collectionFile.delete();
                tempFile.renameTo(collectionFile);
                index = newIndex;

                IndexManager.saveIndex(IndexManager.getIndexFile(collectionFile), index);
                WALManager.clearWAL(collectionFile);

                log.info("Deleted document: {}", matchedDocId);

                return ResponseUtils.createSuccessResponse("Document deleted", Map.of(
                        "deletedCount", 1,
                        "documentId", matchedDocId
                ));

            } finally {
                LockManager.releaseWriteLock(lockKey);
            }

        } catch (Exception e) {
            log.error("Error deleting document: {}", e.getMessage(), e);
            return ResponseUtils.createErrorResponse(e.getMessage());
        }
    }

    private boolean isIdOnlyFilter(Map<String, Object> filter) {
        if (filter == null || filter.isEmpty()) {
            return false;
        }
        return filter.size() == 1 && filter.containsKey("_id");
    }

    private String extractSingleId(Map<String, Object> filter) {
        Object idValue = filter.get("_id");
        if (idValue instanceof String) {
            return (String) idValue;
        }
        return null;
    }
}
