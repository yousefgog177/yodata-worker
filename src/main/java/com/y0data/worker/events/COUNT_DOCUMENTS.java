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
public class COUNT_DOCUMENTS {

    private static final Logger log = LoggerFactory.getLogger(COUNT_DOCUMENTS.class);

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

            if (collectionName == null || collectionName.isEmpty()) {
                return ResponseUtils.createErrorResponse("collectionName is required");
            }

            log.info("Counting documents in collection: {} with filter: {}", collectionName, filter);

            // Check if database exists
            File databaseFolder = new File(BASE_PATH, databaseId);
            if (!databaseFolder.exists()) {
                return ResponseUtils.createErrorResponse("Database does not exist");
            }

            File collectionsFolder = new File(databaseFolder, "Collections");
            File collectionFile = new File(collectionsFolder, collectionName + ".bin");

            // Return 0 if collection doesn't exist
            if (!collectionFile.exists()) {
                return ResponseUtils.createSuccessResponse("Collection does not exist", Map.of("count", 0));
            }

            // Read and count documents
            try (FileInputStream fis = new FileInputStream(collectionFile)) {
                byte[] fileData = fis.readAllBytes();

                if (fileData.length == 0) {
                    return ResponseUtils.createSuccessResponse("No documents found", Map.of("count", 0));
                }

                int count = 0;
                int offset = 0;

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
                        count++;
                    }
                }

                return ResponseUtils.createSuccessResponse("Documents counted", Map.of("count", count));
            }

        } catch (Exception e) {
            log.error("Error counting documents: {}", e.getMessage(), e);
            return ResponseUtils.createErrorResponse(e.getMessage());
        }
    }
}
