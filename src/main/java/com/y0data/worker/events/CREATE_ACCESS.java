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
import java.util.List;
import java.util.Map;

@Component
public class CREATE_ACCESS {

    private static final Logger log = LoggerFactory.getLogger(CREATE_ACCESS.class);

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

            String databaseId = (String) data.get("databaseId");
            String token = (String) data.get("token");
            String username = (String) data.get("_id");
            String password = (String) data.get("password");
            List<String> access = (List<String>) data.get("access");

            if (databaseId == null || databaseId.isEmpty()) {
                return createErrorResponse("databaseId is required");
            }

            if (token == null || token.isEmpty()) {
                return createErrorResponse("token is required");
            }

            if (username == null || username.isEmpty()) {
                return createErrorResponse("username is required");
            }

            if (password == null || password.isEmpty()) {
                return createErrorResponse("password is required");
            }

            log.info("Creating access for user: {} in database: {}", username, databaseId);

            // Check if database exists
            File databaseFolder = new File(BASE_PATH, databaseId);
            if (!databaseFolder.exists()) {
                return createErrorResponse("Database does not exist: " + databaseId);
            }

            // Validate token from details.json
            File detailsFile = new File(databaseFolder, "details.json");
            if (!detailsFile.exists()) {
                return createErrorResponse("Database details not found");
            }

            try {
                Map<String, Object> details = objectMapper.readValue(detailsFile, Map.class);
                String storedToken = (String) details.get("token");

                if (storedToken == null) {
                    log.warn("No token found in database details");
                    return createErrorResponse("Invalid database token");
                }

                // Check if token matches - support both hashed (new) and plain (old) tokens for backward compatibility
                boolean isValidToken = false;
                
                // Check if stored token is hashed (BCrypt hashes start with $2a$, $2b$, or $2y$)
                if (storedToken.startsWith("$2a$") || storedToken.startsWith("$2b$") || storedToken.startsWith("$2y$")) {
                    // New version: stored token is hashed, compare using BCrypt
                    isValidToken = passwordEncoder.matches(token, storedToken);
                    log.debug("Validating against hashed token");
                } else {
                    // Old version: stored token is plain text, compare directly
                    isValidToken = token.equals(storedToken);
                    log.debug("Validating against plain token (old version)");
                }

                if (!isValidToken) {
                    log.warn("Invalid token for database: {}", databaseId);
                    return createErrorResponse("Invalid database token");
                }
            } catch (Exception e) {
                log.error("Error validating token: {}", e.getMessage());
                return createErrorResponse("Failed to validate token");
            }

            File accessFolder = new File(databaseFolder, "access");
            if (!accessFolder.exists()) {
                accessFolder.mkdirs();
            }

            // Hash the password before saving
            String hashedPassword = passwordEncoder.encode(password);

            // Create access file for the user
            Map<String, Object> accessData = new HashMap<>();
            accessData.put("username", username);
            accessData.put("password", hashedPassword);
            accessData.put("access", access != null ? access : List.of());
            accessData.put("createdAt", System.currentTimeMillis());

            File accessFile = new File(accessFolder, username + ".json");
            if (accessFile.exists()) {
                return createErrorResponse("Database access exist");
            }

            try (FileWriter writer = new FileWriter(accessFile)) {
                objectMapper.writerWithDefaultPrettyPrinter().writeValue(writer, accessData);
            }

            log.info("Access created successfully for user: {}", username);
            log.info("Access file saved to: {}", accessFile.getAbsolutePath());

            return createSuccessResponse("Access created successfully", Map.of(
                    "databaseId", databaseId,
                    "username", username,
                    "accessFile", accessFile.getAbsolutePath()
            ));

        } catch (Exception e) {
            log.error("Error creating access: {}", e.getMessage(), e);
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
