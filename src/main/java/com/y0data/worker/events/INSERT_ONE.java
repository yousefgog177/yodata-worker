package com.y0data.worker.events;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.y0data.worker.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.RandomAccessFile;
import java.util.Base64;
import java.util.Map;

@Component
public class INSERT_ONE {

    private static final Logger log = LoggerFactory.getLogger(INSERT_ONE.class);

    @Value("${data.directory:./y0data-storage}")
    private String BASE_PATH;

    private final ObjectMapper objectMapper = new ObjectMapper();

    public Map<String, Object> handle(Map<String, Object> message) {
        try {
            String connectionId = (String) message.get("connectionId");

            // Validate connection is authenticated
            SessionManager.SessionValidation validation = SessionManager.validateConnection(connectionId);
            if (!validation.isValid()) {
                return ResponseUtils.createErrorResponse(validation.getErrorMessage());
            }

            SessionManager.Session session = validation.getSession();
            String databaseId = session.databaseId;

            Map<String, Object> data = (Map<String, Object>) message.get("data");

            if (data == null) {
                data = new java.util.HashMap<>();
            }

            String collectionName = (String) data.get("collectionName");
            String bsonBase64 = (String) data.get("document");

            if (collectionName == null || collectionName.isEmpty()) {
                return ResponseUtils.createErrorResponse("collectionName is required");
            }

            if (bsonBase64 == null || bsonBase64.isEmpty()) {
                return ResponseUtils.createErrorResponse("document (BSON) is required");
            }

            log.info("Inserting document into collection: {} in database: {}", collectionName, databaseId);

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

            // Decode BSON from base64
            byte[] bsonData = Base64.getDecoder().decode(bsonBase64);

            // Extract _id from BSON or generate new one
            String documentId = BSONUtils.extractOrGenerateId(bsonData);

            // ✅ Fix #4: Acquire write lock
            String lockKey = collectionFile.getAbsolutePath();
            LockManager.acquireWriteLock(lockKey);

            try {
                // ✅ Fix #2: Replay WAL if exists
                WALManager.replayWAL(collectionFile);

                // ✅ Load index for O(1) duplicate check
                Map<String, Long> index = IndexManager.loadIndex(collectionFile);

                // Check for duplicate _id using index (O(1))
                if (IndexManager.exists(index, documentId)) {
                    return ResponseUtils.createErrorResponse("E11000 duplicate key error: document with _id '" + documentId + "' already exists");
                }

                // Append to collection file
                long docOffset;
                try (RandomAccessFile raf = new RandomAccessFile(collectionFile, "rw")) {
                    docOffset = raf.length();
                    raf.seek(docOffset);

                    byte[] docIdBytes = documentId.getBytes("UTF-8");

                    // ✅ Fix #2: Log to WAL before write
                    WALManager.logOperation(collectionFile,
                            new WALManager.WALEntry(WALManager.Operation.INSERT,
                                    documentId, docOffset, bsonData.length));

                    // Write document ID length
                    raf.write(BSONUtils.intToBytes(docIdBytes.length));

                    // Write document ID
                    raf.write(docIdBytes);

                    // Write BSON data length
                    raf.write(BSONUtils.intToBytes(bsonData.length));

                    // Write BSON data
                    raf.write(bsonData);
                }

                // ✅ Update and save index
                IndexManager.addToIndex(index, documentId, docOffset);
                IndexManager.saveIndex(IndexManager.getIndexFile(collectionFile), index);

                // ✅ Fix #2: Clear WAL after success
                WALManager.clearWAL(collectionFile);

                log.info("Document inserted successfully with ID: {}", documentId);
                log.info("Collection file: {}", collectionFile.getAbsolutePath());

                return ResponseUtils.createSuccessResponse("Document inserted successfully", Map.of(
                        "databaseId", databaseId,
                        "collectionName", collectionName,
                        "documentId", documentId,
                        "bsonLength", bsonData.length
                ));

            } finally {
                // ✅ Fix #4: Always release lock
                LockManager.releaseWriteLock(lockKey);
            }

        } catch (Exception e) {
            log.error("Error inserting document: {}", e.getMessage(), e);
            return ResponseUtils.createErrorResponse(e.getMessage());
        }
    }
}
