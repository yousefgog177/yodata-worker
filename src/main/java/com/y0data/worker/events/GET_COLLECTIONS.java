package com.y0data.worker.events;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.ObjectMapper;

@Component
public class GET_COLLECTIONS {

    private static final Logger log = LoggerFactory.getLogger(GET_COLLECTIONS.class);
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final BCryptPasswordEncoder passwordEncoder = new BCryptPasswordEncoder();

    @Value("${data.directory:./y0data-storage}")
    private String BASE_PATH;

    public Map<String, Object> handle(Map<String, Object> data) {
        try {
            log.info("[GET_COLLECTIONS] Received request");

            // Extract data - handle nested structure
            Map<String, Object> requestData = (Map<String, Object>) data.get("data");
            if (requestData == null) {
                requestData = data;
            }

            String databaseId = (String) requestData.get("databaseId");
            String token = (String) requestData.get("token");

            log.info("[GET_COLLECTIONS] Database ID: {}", databaseId);
            log.info("[GET_COLLECTIONS] Token: {}", token);

            if (databaseId == null || token == null) {
                log.error("[GET_COLLECTIONS] Missing required fields");
                return Map.of("success", false, "error", "Missing databaseId or token");
            }

            // Verify database exists
            File dbDir = new File(BASE_PATH, databaseId);
            if (!dbDir.exists() || !dbDir.isDirectory()) {
                log.error("[GET_COLLECTIONS] Database not found: {}", databaseId);
                return Map.of("success", false, "error", "Database not found");
            }

            // Verify token
            File detailsFile = new File(dbDir, "details.json");
            if (!detailsFile.exists()) {
                log.error("[GET_COLLECTIONS] Details file not found");
                return Map.of("success", false, "error", "Database details not found");
            }

            Map<String, Object> details = objectMapper.readValue(detailsFile, Map.class);
            String storedToken = (String) details.get("token");

            log.info("[GET_COLLECTIONS] Comparing tokens - Request: '{}', Stored: '{}'", token, storedToken);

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
                log.error("[GET_COLLECTIONS] Invalid token");
                return Map.of("success", false, "error", "Invalid token");
            }

            // List collections
            File collectionsDir = new File(dbDir, "Collections");
            if (!collectionsDir.exists() || !collectionsDir.isDirectory()) {
                log.info("[GET_COLLECTIONS] Collections directory not found, returning empty list");
                return Map.of("success", true, "collections", new ArrayList<>());
            }

            File[] collectionFiles = collectionsDir.listFiles((dir, name) -> name.endsWith(".bin"));
            List<String> collections = new ArrayList<>();

            if (collectionFiles != null) {
                for (File collectionFile : collectionFiles) {
                    // Remove .bin extension to get collection name
                    String collectionName = collectionFile.getName().replace(".bin", "");
                    collections.add(collectionName);
                }
            }

            log.info("[GET_COLLECTIONS] Found {} collections", collections.size());
            return Map.of("success", true, "collections", collections);

        } catch (Exception e) {
            log.error("[GET_COLLECTIONS] Error: ", e);
            return Map.of("success", false, "error", "Internal server error: " + e.getMessage());
        }
    }
}
