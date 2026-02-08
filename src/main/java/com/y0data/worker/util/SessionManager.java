package com.y0data.worker.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class SessionManager {

    private static final Logger log = LoggerFactory.getLogger(SessionManager.class);
    private static final Map<String, Session> activeConnections = new ConcurrentHashMap<>();

    /**
     * Authenticate a connection after successful login
     *
     * @param connectionId Unique identifier for the TCP connection (e.g.,
     * socket address)
     */
    public static void authenticateConnection(String connectionId, String databaseId, String username, String permission) {
        Session session = new Session(databaseId, username, permission, System.currentTimeMillis());
        activeConnections.put(connectionId, session);
        log.info("[SESSION] Connection {} authenticated for user '{}' on database '{}' with permission '{}'",
                connectionId, username, databaseId, permission);
    }

    /**
     * Check if a connection is authenticated
     */
    public static SessionValidation validateConnection(String connectionId) {
        if (connectionId == null || connectionId.trim().isEmpty()) {
            return SessionValidation.error("Connection ID is required");
        }

        Session session = activeConnections.get(connectionId);

        if (session == null) {
            log.warn("[SESSION] Connection {} is not authenticated", connectionId);
            return SessionValidation.error("Not authenticated. Please call AUTHENTICATE first.");
        }

        log.debug("[SESSION] Connection {} validated for user '{}' on database '{}'",
                connectionId, session.username, session.databaseId);
        return SessionValidation.success(session);
    }

    /**
     * Check if connection is authenticated (simple boolean check)
     */
    public static boolean isAuthenticated(String connectionId) {
        return activeConnections.containsKey(connectionId);
    }

    /**
     * Remove authentication when connection closes
     */
    public static void disconnectConnection(String connectionId) {
        Session removed = activeConnections.remove(connectionId);
        if (removed != null) {
            log.info("[SESSION] Connection {} disconnected (user: '{}')", connectionId, removed.username);
        }
    }

    /**
     * Get active connection count (for monitoring)
     */
    public static int getActiveConnectionCount() {
        return activeConnections.size();
    }

    public static class Session {

        public final String databaseId;
        public final String username;
        public final String permission;
        public final long createdAt;

        public Session(String databaseId, String username, String permission, long createdAt) {
            this.databaseId = databaseId;
            this.username = username;
            this.permission = permission;
            this.createdAt = createdAt;
        }
    }

    public static class SessionValidation {

        private final boolean valid;
        private final String errorMessage;
        private final Session session;

        private SessionValidation(boolean valid, String errorMessage, Session session) {
            this.valid = valid;
            this.errorMessage = errorMessage;
            this.session = session;
        }

        public static SessionValidation success(Session session) {
            return new SessionValidation(true, null, session);
        }

        public static SessionValidation error(String errorMessage) {
            return new SessionValidation(false, errorMessage, null);
        }

        public boolean isValid() {
            return valid;
        }

        public String getErrorMessage() {
            return errorMessage;
        }

        public Session getSession() {
            return session;
        }
    }
}
