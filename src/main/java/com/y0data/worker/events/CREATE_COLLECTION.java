package com.y0data.worker.events;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.FileWriter;
import java.io.RandomAccessFile;
import java.util.HashMap;
import java.util.Map;

@Component
public class CREATE_COLLECTION {

    private static final Logger log = LoggerFactory.getLogger(CREATE_COLLECTION.class);

    @Value("${data.directory:./y0data-storage}")
    private String BASE_PATH;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public Map<String, Object> handle(Map<String, Object> message) {
        try {
            String connectionId = (String) message.get("connectionId");

            // Validate connection is authenticated
            com.y0data.worker.util.SessionManager.SessionValidation validation
                    = com.y0data.worker.util.SessionManager.validateConnection(connectionId);
            if (!validation.isValid()) {
                return createErrorResponse(validation.getErrorMessage());
            }

            com.y0data.worker.util.SessionManager.Session session = validation.getSession();
            String databaseId = session.databaseId;

            Map<String, Object> data = (Map<String, Object>) message.get("data");
            if (data == null) {
                data = new java.util.HashMap<>();
            }

            String collectionName = (String) data.get("collectionName");

            if (collectionName == null || collectionName.isEmpty()) {
                return createErrorResponse("collectionName is required");
            }

            log.info("Creating collection: {} in database: {}", collectionName, databaseId);

            // Check if database exists
            File databaseFolder = new File(BASE_PATH, databaseId);
            if (!databaseFolder.exists()) {
                return createErrorResponse("Database does not exist");
            }

            File collectionsFolder = new File(databaseFolder, "Collections");
            if (!collectionsFolder.exists()) {
                collectionsFolder.mkdirs();
            }

            // Create collection file as .bin
            File collectionFile = new File(collectionsFolder, collectionName + ".bin");

            if (collectionFile.exists()) {
                return createErrorResponse("Collection already exists: " + collectionName);
            }

            // Create empty binary file for BSON storage
            collectionFile.createNewFile();

            log.info("Collection created successfully: {}", collectionName);
            log.info("Collection file: {}", collectionFile.getAbsolutePath());

            return createSuccessResponse("Collection created successfully", Map.of(
                    "databaseId", databaseId,
                    "collectionName", collectionName,
                    "path", collectionFile.getAbsolutePath()
            ));

        } catch (Exception e) {
            log.error("Error creating collection: {}", e.getMessage(), e);
            return createErrorResponse(e.getMessage());
        }
    }

    private Map<String, Object> createSuccessResponse(String message, Map<String, Object> data) {
        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("message", message);
        response.put("data", data);
        return response;
    }

    private Map<String, Object> createErrorResponse(String error) {
        Map<String, Object> response = new HashMap<>();
        response.put("success", false);
        response.put("error", error);
        return response;
    }
}
