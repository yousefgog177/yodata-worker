package com.y0data.worker.events;

import java.io.File;
import java.util.HashMap;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.y0data.worker.util.SessionManager;

@Component
public class AUTHENTICATE {

    private static final Logger log = LoggerFactory.getLogger(AUTHENTICATE.class);

    @Value("${data.directory:./y0data-storage}")
    private String BASE_PATH;

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final BCryptPasswordEncoder passwordEncoder = new BCryptPasswordEncoder();

    public Map<String, Object> handle(Map<String, Object> message) {
        try {
            String connectionId = (String) message.get("connectionId");
            Map<String, Object> data = (Map<String, Object>) message.get("data");

            if (data == null) {
                return createErrorResponse("No data provided");
            }

            String databaseId = (String) data.get("databaseId");
            String username = (String) data.get("username");
            String password = (String) data.get("password");
            String token = (String) data.get("token");

            if (databaseId == null || databaseId.isEmpty()) {
                return createErrorResponse("databaseId is required");
            }

            // Check if database exists
            File databaseFolder = new File(BASE_PATH, databaseId);
            if (!databaseFolder.exists()) {
                return createErrorResponse("Database does not exist");
            }

            // METHOD 1: Authenticate with username + password
            if (username != null && !username.isEmpty() && password != null && !password.isEmpty()) {
                return authenticateWithCredentials(connectionId, databaseId, username, password, databaseFolder);
            }

            // METHOD 2: Authenticate with token
            if (token != null && !token.isEmpty()) {
                return authenticateWithToken(connectionId, databaseId, token, databaseFolder);
            }

            return createErrorResponse("Either (username + password) or (token) is required");

        } catch (Exception e) {
            log.error("Error during authentication: {}", e.getMessage(), e);
            return createErrorResponse(e.getMessage());
        }
    }

    private Map<String, Object> authenticateWithCredentials(String connectionId, String databaseId,
            String username, String password, File databaseFolder) {
        try {
            log.info("Authenticating user: {} for database: {}", username, databaseId);

            // Check if user access file exists
            File accessFolder = new File(databaseFolder, "access");
            File accessFile = new File(accessFolder, username + ".json");

            if (!accessFile.exists()) {
                log.warn("User not found: {}", username);
                return createErrorResponse("Invalid credentials");
            }

            // Read and validate credentials
            Map<String, Object> accessData = objectMapper.readValue(accessFile, Map.class);
            String storedPassword = (String) accessData.get("password");

            if (storedPassword == null || !passwordEncoder.matches(password, storedPassword)) {
                log.warn("Invalid password for user: {}", username);
                return createErrorResponse("Invalid credentials");
            }

            // Get user permission level
            String permission = (String) accessData.get("permission");
            if (permission == null) {
                permission = "read";
            }

            // Authenticate this connection
            SessionManager.authenticateConnection(connectionId, databaseId, username, permission);

            log.info("Authentication successful for user: {} on connection: {}", username, connectionId);

            return createSuccessResponse("Authentication successful", Map.of(
                    "databaseId", databaseId,
                    "username", username,
                    "permission", permission,
                    "method", "credentials"
            ));

        } catch (Exception e) {
            log.error("Error reading access file: {}", e.getMessage());
            return createErrorResponse("Authentication failed");
        }
    }

    private Map<String, Object> authenticateWithToken(String connectionId, String databaseId,
            String token, File databaseFolder) {
        try {
            log.info("Authenticating with token for database: {}", databaseId);

            // Verify database token
            File detailsFile = new File(databaseFolder, "details.json");
            if (!detailsFile.exists()) {
                return createErrorResponse("Database details not found");
            }

            Map<String, Object> details = objectMapper.readValue(detailsFile, Map.class);
            String storedToken = (String) details.get("token");

            if (storedToken == null) {
                log.warn("No token found in database details");
                return createErrorResponse("Invalid token");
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
                log.warn("Invalid database token");
                return createErrorResponse("Invalid token");
            }

            // Token authentication gives admin permission by default
            String username = "token-user";
            String permission = "admin";

            // Authenticate this connection
            SessionManager.authenticateConnection(connectionId, databaseId, username, permission);

            log.info("Token authentication successful for database: {} on connection: {}", databaseId, connectionId);

            return createSuccessResponse("Authentication successful", Map.of(
                    "databaseId", databaseId,
                    "username", username,
                    "permission", permission,
                    "method", "token"
            ));

        } catch (Exception e) {
            log.error("Error validating token: {}", e.getMessage());
            return createErrorResponse("Token authentication failed");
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
