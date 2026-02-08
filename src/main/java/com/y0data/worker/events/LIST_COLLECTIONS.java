package com.y0data.worker.events;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.y0data.worker.util.SessionManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.File;
import java.util.*;

@Component
public class LIST_COLLECTIONS {

    private static final Logger log = LoggerFactory.getLogger(LIST_COLLECTIONS.class);
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${data.directory:./y0data-storage}")
    private String BASE_PATH;

    public Map<String, Object> handle(Map<String, Object> data) {
        try {
            String connectionId = (String) data.get("connectionId");

            // Validate connection is authenticated
            SessionManager.SessionValidation validation = SessionManager.validateConnection(connectionId);
            if (!validation.isValid()) {
                return Map.of("success", false, "error", validation.getErrorMessage());
            }

            SessionManager.Session session = validation.getSession();
            String databaseId = session.databaseId;

            log.info("[LIST_COLLECTIONS] User '{}' requesting collections for database '{}'",
                    session.username, databaseId);

            // Verify database exists
            File dbDir = new File(BASE_PATH, databaseId);
            if (!dbDir.exists()) {
                return Map.of("success", false, "error", "Database not found");
            }

            // No need to verify database token - session already validated
            // Read collections directory
            File collectionsDir = new File(dbDir, "Collections");
            List<String> collections = new ArrayList<>();

            if (collectionsDir.exists() && collectionsDir.isDirectory()) {
                File[] collectionFiles = collectionsDir.listFiles((dir, name) -> name.endsWith(".bin"));

                if (collectionFiles != null) {
                    for (File collectionFile : collectionFiles) {
                        // Remove .bin extension to get collection name
                        String collectionName = collectionFile.getName().replace(".bin", "");
                        collections.add(collectionName);
                    }
                }
            }

            log.info("[LIST_COLLECTIONS] Found {} collections for database {}", collections.size(), databaseId);
            return Map.of("success", true, "collections", collections);

        } catch (Exception e) {
            log.error("[LIST_COLLECTIONS] Error: ", e);
            return Map.of("success", false, "error", e.getMessage());
        }
    }
}
