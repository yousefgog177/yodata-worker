package com.y0data.worker.events;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.y0data.worker.util.BSONUtils;
import com.y0data.worker.util.ResponseUtils;
import com.y0data.worker.util.SessionManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.FileInputStream;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;

@Component
public class FIND_ONE {

    private static final Logger log = LoggerFactory.getLogger(FIND_ONE.class);

    @Value("${data.directory:./y0data-storage}")
    private String BASE_PATH;
    private final ObjectMapper objectMapper = new ObjectMapper();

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

            log.info("Finding one document in collection: {} in database: {}", collectionName, databaseId);

            // Check if database exists
            File databaseFolder = new File(BASE_PATH, databaseId);
            if (!databaseFolder.exists()) {
                return ResponseUtils.createErrorResponse("Database does not exist");
            }

            File collectionsFolder = new File(databaseFolder, "Collections");
            File collectionFile = new File(collectionsFolder, collectionName + ".bin");

            // Return null if collection doesn't exist (no error)
            if (!collectionFile.exists()) {
                return ResponseUtils.createSuccessResponse("Collection does not exist", Map.of("document", (Object) null));
            }

            // Read and find document
            try (FileInputStream fis = new FileInputStream(collectionFile)) {
                byte[] fileData = fis.readAllBytes();

                if (fileData.length == 0) {
                    return ResponseUtils.createSuccessResponse("No documents found", Map.of("document", (Object) null));
                }

                int offset = 0;
                while (offset < fileData.length) {
                    // Read document ID length
                    int docIdLen = BSONUtils.bytesToInt(fileData, offset);
                    offset += 4;

                    // Read document ID
                    String docId = new String(fileData, offset, docIdLen, "UTF-8");
                    offset += docIdLen;

                    // Read BSON data length
                    int bsonLen = BSONUtils.bytesToInt(fileData, offset);
                    offset += 4;

                    // Read BSON data
                    byte[] bsonData = new byte[bsonLen];
                    System.arraycopy(fileData, offset, bsonData, 0, bsonLen);
                    offset += bsonLen;

                    // Check if document matches filter (with operator support)
                    if (BSONUtils.matchesFilterWithOperators(bsonData, docId, filter)) {
                        String bsonBase64 = Base64.getEncoder().encodeToString(bsonData);

                        log.info("Document found with ID: {}", docId);

                        return ResponseUtils.createSuccessResponse("Document found", Map.of(
                                "document", Map.of(
                                        "_id", docId,
                                        "bson", bsonBase64
                                )
                        ));
                    }
                }

                // No matching document found
                return ResponseUtils.createSuccessResponse("No matching document found", Map.of("document", (Object) null));
            }

        } catch (Exception e) {
            log.error("Error finding document: {}", e.getMessage(), e);
            return ResponseUtils.createErrorResponse(e.getMessage());
        }
    }
}
