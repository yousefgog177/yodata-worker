package com.y0data.worker.tcp;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.y0data.worker.events.CREATE_DATABASE;
import com.y0data.worker.util.SessionManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Component
public class TcpServer {

    private static final Logger log = LoggerFactory.getLogger(TcpServer.class);

    @Value("${tcp.server.port:5001}")
    private int serverPort;

    private ServerSocket serverSocket;
    private final ExecutorService executorService = Executors.newCachedThreadPool();
    private volatile boolean running = false;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Autowired
    private CREATE_DATABASE createDatabaseHandler;

    @Autowired
    private com.y0data.worker.events.CREATE_ACCESS createAccessHandler;

    @Autowired
    private com.y0data.worker.events.AUTHENTICATE authenticateHandler;

    @Autowired
    private com.y0data.worker.events.CREATE_COLLECTION createCollectionHandler;

    @Autowired
    private com.y0data.worker.events.INSERT_ONE insertOneHandler;

    @Autowired
    private com.y0data.worker.events.FIND_ONE findOneHandler;

    @Autowired
    private com.y0data.worker.events.FIND findHandler;

    @Autowired
    private com.y0data.worker.events.INSERT_MANY insertManyHandler;

    @Autowired
    private com.y0data.worker.events.UPDATE_ONE updateOneHandler;

    @Autowired
    private com.y0data.worker.events.UPDATE_MANY updateManyHandler;

    @Autowired
    private com.y0data.worker.events.DELETE_ONE deleteOneHandler;

    @Autowired
    private com.y0data.worker.events.DELETE_MANY deleteManyHandler;

    @Autowired
    private com.y0data.worker.events.GET_ACCESS_LIST getAccessListHandler;

    @Autowired
    private com.y0data.worker.events.UPDATE_ACCESS updateAccessHandler;

    @Autowired
    private com.y0data.worker.events.DELETE_ACCESS deleteAccessHandler;

    @Autowired
    private com.y0data.worker.events.LIST_COLLECTIONS listCollectionsHandler;

    @Autowired
    private com.y0data.worker.events.GET_COLLECTIONS getCollectionsHandler;

    @Autowired
    private com.y0data.worker.events.COUNT_DOCUMENTS countDocumentsHandler;

    @PostConstruct
    public void start() {
        executorService.submit(() -> {
            try {
                serverSocket = new ServerSocket(serverPort);
                running = true;
                log.info("[WORKER TCP SERVER] Started on port {}", serverPort);

                while (running) {
                    Socket clientSocket = serverSocket.accept();
                    log.info("[WORKER TCP SERVER] Client connected: {}", clientSocket.getInetAddress());
                    executorService.submit(() -> handleClient(clientSocket));
                }
            } catch (IOException e) {
                if (running) {
                    log.error("[WORKER TCP SERVER] Error: {}", e.getMessage());
                }
            }
        });
    }

    private void handleClient(Socket clientSocket) {
        String connectionId = clientSocket.getRemoteSocketAddress().toString();
        log.info("[WORKER TCP SERVER] Client connected: {}", connectionId);

        try (
                BufferedReader reader = new BufferedReader(new InputStreamReader(clientSocket.getInputStream())); PrintWriter writer = new PrintWriter(clientSocket.getOutputStream(), true)) {
            String message;
            while ((message = reader.readLine()) != null) {
                log.info("[WORKER TCP SERVER] Received from {}: {}", connectionId, message);

                Map<String, Object> data = objectMapper.readValue(message, Map.class);
                String type = (String) data.get("type");
                String requestID = (String) data.get("requestID");

                // Add connectionId to data for handlers
                data.put("connectionId", connectionId);

                Map<String, Object> response = processMessage(type, data);
                Map<String, Object> responseWithId = new HashMap<>(response);
                responseWithId.put("requestID", requestID);

                String responseJson = objectMapper.writeValueAsString(responseWithId);
                writer.println(responseJson);
                log.info("[WORKER TCP SERVER] Sent response to {}: {}", connectionId, responseJson);
            }

        } catch (Exception e) {
            log.error("[WORKER TCP SERVER] Client error for {}: ", connectionId, e);
        } finally {
            // Clean up session when connection closes
            SessionManager.disconnectConnection(connectionId);
            try {
                clientSocket.close();
                log.info("[WORKER TCP SERVER] Client disconnected: {}", connectionId);
            } catch (IOException e) {
                log.error("[WORKER TCP SERVER] Error closing socket: {}", e.getMessage());
            }
        }
    }

    private Map<String, Object> processMessage(String type, Map<String, Object> data) {
        try {
            log.info("[WORKER TCP SERVER] Processing message type: {}", type);

            switch (type) {
                case "CREATE_DATABASE":
                    return createDatabaseHandler.handle(data);
                case "CREATE_ACCESS":
                    return createAccessHandler.handle(data);
                case "AUTHENTICATE":
                    return authenticateHandler.handle(data);
                case "CREATE_COLLECTION":
                    return createCollectionHandler.handle(data);
                case "INSERT_ONE":
                    return insertOneHandler.handle(data);
                case "FIND_ONE":
                    return findOneHandler.handle(data);
                case "FIND":
                    return findHandler.handle(data);
                case "INSERT_MANY":
                    return insertManyHandler.handle(data);
                case "UPDATE_ONE":
                    return updateOneHandler.handle(data);
                case "UPDATE_MANY":
                    return updateManyHandler.handle(data);
                case "DELETE_ONE":
                    return deleteOneHandler.handle(data);
                case "DELETE_MANY":
                    return deleteManyHandler.handle(data);
                case "GET_ACCESS_LIST":
                    return getAccessListHandler.handle(data);
                case "UPDATE_ACCESS":
                    return updateAccessHandler.handle(data);
                case "DELETE_ACCESS":
                    return deleteAccessHandler.handle(data);
                case "LIST_COLLECTIONS":
                    return listCollectionsHandler.handle(data);
                case "GET_COLLECTIONS":
                    return getCollectionsHandler.handle(data);
                case "COUNT_DOCUMENTS":
                    return countDocumentsHandler.handle(data);
                default:
                    return Map.of("success", false, "error", "Unknown message type: " + type);
            }
        } catch (Exception e) {
            log.error("[WORKER TCP SERVER] Error processing message: ", e);
            return Map.of("success", false, "error", e.getClass().getName() + ": " + e.getMessage());
        }
    }

    @PreDestroy
    public void stop() {
        running = false;
        try {
            if (serverSocket != null && !serverSocket.isClosed()) {
                serverSocket.close();
            }
            executorService.shutdown();
            log.info("[WORKER TCP SERVER] Stopped");
        } catch (IOException e) {
            log.error("[WORKER TCP SERVER] Error stopping: {}", e.getMessage());
        }
    }
}
