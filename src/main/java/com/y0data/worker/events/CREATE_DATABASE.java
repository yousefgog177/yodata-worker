package com.y0data.worker.events;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.FileWriter;
import java.util.HashMap;
import java.util.Map;

@Component
public class CREATE_DATABASE {

    private static final Logger log = LoggerFactory.getLogger(CREATE_DATABASE.class);

    @Value("${data.directory:./y0data-storage}")
    private String BASE_PATH;

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final BCryptPasswordEncoder passwordEncoder = new BCryptPasswordEncoder();

    public Map<String, Object> handle(Map<String, Object> message) {
        try {
            Map<String, Object> data = (Map<String, Object>) message.get("data");

            if (data == null) {
                return createErrorResponse("No data provided");
            }

            String databaseId = (String) data.get("_id");
            String planID = (String) data.get("planID");
            String token = (String) data.get("token");

            if (databaseId == null || databaseId.isEmpty()) {
                return createErrorResponse("databaseId is required");
            }

            if (token == null || token.isEmpty()) {
                return createErrorResponse("token is required");
            }

            log.info("Creating database: {}", databaseId);

            // Create database folder structure
            File databaseFolder = new File(BASE_PATH, databaseId);
            File accessFolder = new File(databaseFolder, "access");
            File collectionsFolder = new File(databaseFolder, "Collections");

            if (!databaseFolder.exists()) {
                databaseFolder.mkdirs();
            }

            if (!accessFolder.exists()) {
                accessFolder.mkdirs();
            }

            if (!collectionsFolder.exists()) {
                collectionsFolder.mkdirs();
            }

            // Create details.json with database metadata
            // Hash the token for security - it will be stored encrypted
            String hashedToken = passwordEncoder.encode(token);
            
            Map<String, Object> details = new HashMap<>();
            details.put("databaseId", databaseId);
            details.put("planID", planID);
            details.put("token", hashedToken);  // Store hashed token
            details.put("createdAt", System.currentTimeMillis());
            details.put("status", "active");

            File detailsFile = new File(databaseFolder, "details.json");
            try (FileWriter writer = new FileWriter(detailsFile)) {
                objectMapper.writerWithDefaultPrettyPrinter().writeValue(writer, details);
            }

            log.info("Database created successfully: {}", databaseId);
            log.info("Details saved to: {}", detailsFile.getAbsolutePath());
            log.info("Access folder created at: {}", accessFolder.getAbsolutePath());
            log.info("Collections folder created at: {}", collectionsFolder.getAbsolutePath());

            return createSuccessResponse("Database created successfully", Map.of(
                    "databaseId", databaseId,
                    "path", databaseFolder.getAbsolutePath()
            ));

        } catch (Exception e) {
            log.error("Error creating database: {}", e.getMessage(), e);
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
