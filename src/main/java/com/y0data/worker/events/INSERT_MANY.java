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
public class INSERT_MANY {

    private static final Logger log = LoggerFactory.getLogger(INSERT_MANY.class);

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
            List<String> documents = (List<String>) data.get("documents");
            Boolean ordered = data.get("ordered") != null ? (Boolean) data.get("ordered") : false;

            if (collectionName == null || collectionName.isEmpty()) {
                return ResponseUtils.createErrorResponse("collectionName is required");
            }

            if (documents == null || documents.isEmpty()) {
                return ResponseUtils.createErrorResponse("documents array is required and must not be empty");
            }

            log.info("Inserting {} documents into collection: {} (ordered: {})", documents.size(), collectionName, ordered);

            // Check if database exists
            File databaseFolder = new File(BASE_PATH, databaseId);
            if (!databaseFolder.exists()) {
                return ResponseUtils.createErrorResponse("Database does not exist");
            }

            File collectionsFolder = new File(databaseFolder, "Collections");
            File collectionFile = new File(collectionsFolder, collectionName + ".bin");

            // Auto-create collection if it doesn't exist
            if (!collectionFile.exists()) {
                if (!collectionsFolder.exists()) {
                    collectionsFolder.mkdirs();
                }
                collectionFile.createNewFile();
                log.info("Auto-created collection: {}", collectionName);
            }

            // ✅ Fix #4: Collection-level write lock
            String lockKey = collectionFile.getAbsolutePath();
            LockManager.acquireWriteLock(lockKey);

            try {
                // ✅ Fix #2: Replay WAL if exists (recovery from crash)
                WALManager.replayWAL(collectionFile);

                // ✅ Fix #1: Load index O(1) lookup instead of O(n) scan
                Map<String, Long> index = IndexManager.loadIndex(collectionFile);

                List<Map<String, Object>> insertedDocs = new ArrayList<>();
                List<Map<String, Object>> errors = new ArrayList<>();
                int successCount = 0;

                // ✅ Fix #3.1: Open file once, write all docs
                try (RandomAccessFile raf = new RandomAccessFile(collectionFile, "rw")) {
                    long currentOffset = raf.length(); // Start at end
                    raf.seek(currentOffset);

                    // Process each document
                    for (int i = 0; i < documents.size(); i++) {
                        try {
                            String bsonBase64 = documents.get(i);

                            // Decode BSON from base64
                            byte[] bsonData = Base64.getDecoder().decode(bsonBase64);

                            // Extract _id from BSON or generate new one
                            String documentId = BSONUtils.extractOrGenerateId(bsonData);

                            // ✅ Check for duplicate using index (O(1))
                            if (IndexManager.exists(index, documentId)) {
                                Map<String, Object> error = new HashMap<>();
                                error.put("index", i);
                                error.put("_id", documentId);
                                error.put("error", "E11000 duplicate key error: document with _id '" + documentId + "' already exists");
                                errors.add(error);

                                // ✅ Fix #3.3: ordered mode stops on first error
                                if (ordered) {
                                    log.warn("Stopping insertMany at index {} due to error (ordered=true)", i);
                                    break;
                                }
                                continue;
                            }

                            byte[] docIdBytes = documentId.getBytes("UTF-8");
                            long docOffset = currentOffset;

                            // ✅ Fix #2: Log to WAL before write
                            WALManager.logOperation(collectionFile,
                                    new WALManager.WALEntry(WALManager.Operation.INSERT,
                                            documentId, docOffset, bsonData.length));

                            // Write document to file
                            raf.write(BSONUtils.intToBytes(docIdBytes.length));
                            raf.write(docIdBytes);
                            raf.write(BSONUtils.intToBytes(bsonData.length));
                            raf.write(bsonData);

                            // Update offset
                            currentOffset += 4 + docIdBytes.length + 4 + bsonData.length;

                            // ✅ Add to index
                            IndexManager.addToIndex(index, documentId, docOffset);

                            Map<String, Object> insertedDoc = new HashMap<>();
                            insertedDoc.put("index", i);
                            insertedDoc.put("_id", documentId);
                            insertedDocs.add(insertedDoc);
                            successCount++;

                        } catch (Exception e) {
                            Map<String, Object> error = new HashMap<>();
                            error.put("index", i);
                            error.put("error", e.getMessage());
                            errors.add(error);

                            if (ordered) {
                                log.warn("Stopping insertMany at index {} due to error (ordered=true)", i);
                                break;
                            }
                        }
                    }
                }

                // ✅ Save updated index to disk
                IndexManager.saveIndex(IndexManager.getIndexFile(collectionFile), index);

                // ✅ Fix #2: Clear WAL after successful commit
                WALManager.clearWAL(collectionFile);

                log.info("Inserted {} documents successfully, {} errors", successCount, errors.size());

                Map<String, Object> resultData = new HashMap<>();
                resultData.put("databaseId", databaseId);
                resultData.put("collectionName", collectionName);
                resultData.put("insertedCount", successCount);
                resultData.put("insertedIds", insertedDocs);

                if (!errors.isEmpty()) {
                    resultData.put("errors", errors);
                }

                return ResponseUtils.createSuccessResponse("Inserted " + successCount + " documents", resultData);

            } finally {
                // ✅ Fix #4: Always release lock
                LockManager.releaseWriteLock(lockKey);
            }

        } catch (Exception e) {
            log.error("Error inserting documents: {}", e.getMessage(), e);
            return ResponseUtils.createErrorResponse(e.getMessage());
        }
    }
}
