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
public class GET_ACCESS_LIST {

    private static final Logger log = LoggerFactory.getLogger(GET_ACCESS_LIST.class);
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

            if (databaseId == null || token == null) {
                return Map.of("success", false, "error", "Missing databaseId or token");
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

            log.info("[GET_ACCESS_LIST] Comparing tokens - Request: '{}', Stored: '{}'", token, storedToken);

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

            // Read access directory
            File accessDir = new File(dbDir, "access");
            List<Map<String, Object>> accessList = new ArrayList<>();

            if (accessDir.exists() && accessDir.isDirectory()) {
                File[] accessFiles = accessDir.listFiles((dir, name) -> name.endsWith(".json"));

                if (accessFiles != null) {
                    for (File accessFile : accessFiles) {
                        try {
                            Map<String, Object> accessData = objectMapper.readValue(accessFile, Map.class);
                            accessList.add(accessData);
                        } catch (Exception e) {
                            log.warn("Failed to read access file: {}", accessFile.getName());
                        }
                    }
                }
            }

            return Map.of(
                    "success", true,
                    "data", Map.of("access", accessList)
            );

        } catch (Exception e) {
            log.error("Error getting access list: {}", e.getMessage());
            return Map.of("success", false, "error", e.getMessage());
        }
    }
}
