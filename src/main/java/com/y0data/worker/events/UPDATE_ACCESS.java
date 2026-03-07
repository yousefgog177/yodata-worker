package com.y0data.worker.events;

import java.io.File;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.ObjectMapper;

@Component
public class UPDATE_ACCESS {

    private static final Logger log = LoggerFactory.getLogger(UPDATE_ACCESS.class);
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final BCryptPasswordEncoder passwordEncoder = new BCryptPasswordEncoder();

    @Value("${data.directory:./y0data-storage}")
    private String BASE_PATH;

    public Map<String, Object> handle(Map<String, Object> data) {
        try {
            // Extract nested data
            Map<String, Object> requestData = (Map<String, Object>) data.get("data");
            if (requestData == null) {
                requestData = data; // Fallback if data is not nested
            }

            String databaseId = (String) requestData.get("databaseId");
            String token = (String) requestData.get("token");
            String username = (String) requestData.get("username");
            List<String> access = (List<String>) requestData.get("access");

            if (databaseId == null || token == null || username == null || access == null) {
                return Map.of("success", false, "error", "Missing required fields");
            }

            // Verify database exists
            File dbDir = new File(BASE_PATH, databaseId);
            if (!dbDir.exists()) {
                return Map.of("success", false, "error", "Database not found");
            }

            // Verify database token
            File detailsFile = new File(dbDir, "details.json");
            if (!detailsFile.exists()) {
                return Map.of("success", false, "error", "Database details not found");
            }

            Map<String, Object> details = objectMapper.readValue(detailsFile, Map.class);
            String storedToken = (String) details.get("token");

            log.info("[UPDATE_ACCESS] Comparing tokens - Request: '{}', Stored: '{}'", token, storedToken);

            // Check if token matches - support both hashed (new) and plain (old) tokens for backward compatibility
            boolean isValidToken = false;
            if (storedToken != null) {
                if (storedToken.startsWith("$2a$") || storedToken.startsWith("$2b$") || storedToken.startsWith("$2y$")) {
                    isValidToken = passwordEncoder.matches(token, storedToken);
                } else {
                    isValidToken = token.equals(storedToken);
                }
            }

            if (!isValidToken) {
                return Map.of("success", false, "error", "Invalid token");
            }

            // Update access file
            File accessDir = new File(dbDir, "access");
            accessDir.mkdirs();

            File accessFile = new File(accessDir, username + ".json");
            if (!accessFile.exists()) {
                return Map.of("success", false, "error", "User access not found");
            }

            Map<String, Object> accessData = Map.of(
                    "username", username,
                    "access", access,
                    "updatedAt", System.currentTimeMillis()
            );

            objectMapper.writeValue(accessFile, accessData);

            log.info("Updated access for user {} in database {}", username, databaseId);

            return Map.of(
                    "success", true,
                    "data", accessData
            );

        } catch (Exception e) {
            log.error("Error updating access: {}", e.getMessage());
            return Map.of("success", false, "error", e.getMessage());
        }
    }
}
