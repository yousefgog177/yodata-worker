package com.y0data.worker.events;

import com.y0data.worker.util.BSONUtils;
import com.y0data.worker.util.ResponseUtils;
import com.y0data.worker.util.SessionManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.FileInputStream;
import java.util.*;

@Component
public class FIND {

    private static final Logger log = LoggerFactory.getLogger(FIND.class);

    @Value("${data.directory:./y0data-storage}")
    private String BASE_PATH;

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
                data = new HashMap<>();
            }

            String collectionName = (String) data.get("collectionName");
            Map<String, Object> filter = (Map<String, Object>) data.get("filter");
            Integer limit = data.get("limit") != null ? (Integer) data.get("limit") : 20;
            Integer skip = data.get("skip") != null ? (Integer) data.get("skip") : 0;

            if (collectionName == null || collectionName.isEmpty()) {
                return ResponseUtils.createErrorResponse("collectionName is required");
            }

            log.info("Finding documents in collection: {} with filter: {}", collectionName, filter);

            // Check if database exists
            File databaseFolder = new File(BASE_PATH, databaseId);
            if (!databaseFolder.exists()) {
                return ResponseUtils.createErrorResponse("Database does not exist");
            }

            File collectionsFolder = new File(databaseFolder, "Collections");
            File collectionFile = new File(collectionsFolder, collectionName + ".bin");

            // Return empty array if collection doesn't exist (no error)
            if (!collectionFile.exists()) {
                return ResponseUtils.createSuccessResponse("Collection does not exist", Map.of("documents", Collections.emptyList()));
            }

            // Read and find documents
            try (FileInputStream fis = new FileInputStream(collectionFile)) {
                byte[] fileData = fis.readAllBytes();

                if (fileData.length == 0) {
                    return ResponseUtils.createSuccessResponse("No documents found", Map.of("documents", Collections.emptyList()));
                }

                List<Map<String, Object>> documents = new ArrayList<>();
                int offset = 0;
                int skipped = 0;

                while (offset < fileData.length) {
                    // Read document ID length
                    if (offset + 4 > fileData.length) {
                        break;
                    }
                    int docIdLength = BSONUtils.bytesToInt(fileData, offset);
                    offset += 4;

                    // Read document ID
                    if (offset + docIdLength > fileData.length) {
                        break;
                    }
                    String docId = new String(fileData, offset, docIdLength, "UTF-8");
                    offset += docIdLength;

                    // Read BSON data length
                    if (offset + 4 > fileData.length) {
                        break;
                    }
                    int bsonLength = BSONUtils.bytesToInt(fileData, offset);
                    offset += 4;

                    // Read BSON data
                    if (offset + bsonLength > fileData.length) {
                        break;
                    }
                    byte[] bsonData = Arrays.copyOfRange(fileData, offset, offset + bsonLength);
                    offset += bsonLength;

                    // Apply filter (with operator support)
                    if (BSONUtils.matchesFilterWithOperators(bsonData, docId, filter)) {
                        // Apply skip
                        if (skipped < skip) {
                            skipped++;
                            continue;
                        }

                        // Apply limit
                        if (limit != null && documents.size() >= limit) {
                            break;
                        }

                        // Add document with base64 BSON
                        Map<String, Object> doc = new HashMap<>();
                        doc.put("_id", docId);
                        doc.put("bson", Base64.getEncoder().encodeToString(bsonData));
                        documents.add(doc);
                    }
                }

                return ResponseUtils.createSuccessResponse("Documents found", Map.of(
                        "documents", documents,
                        "count", documents.size()
                ));
            }

        } catch (Exception e) {
            log.error("Error finding documents: {}", e.getMessage(), e);
            return ResponseUtils.createErrorResponse(e.getMessage());
        }
    }
}
