package com.y0data.worker.events;

import com.y0data.worker.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.*;

@Component
public class UPDATE_ONE {

    private static final Logger log = LoggerFactory.getLogger(UPDATE_ONE.class);

    @Value("${data.directory:./y0data-storage}")
    private String BASE_PATH;

    public Map<String, Object> handle(Map<String, Object> message) {
        try {
            // Validate connection authentication
            String connectionId = (String) message.get("connectionId");
            SessionManager.SessionValidation validation = SessionManager.validateConnection(connectionId);
            if (!validation.isValid()) {
                return ResponseUtils.createErrorResponse(validation.getErrorMessage());
            }
            SessionManager.Session session = validation.getSession();
            String databaseId = session.databaseId;

            Map<String, Object> data = (Map<String, Object>) message.get("data");
            if (data == null) {
                data = new HashMap<>();
            }

            String collectionName = (String) data.get("collectionName");
            Map<String, Object> filter = (Map<String, Object>) data.get("filter");
            Object updateData = data.get("update");

            if (collectionName == null || collectionName.isEmpty()) {
                return ResponseUtils.createErrorResponse("collectionName is required");
            }

            if (updateData == null) {
                return ResponseUtils.createErrorResponse("update is required");
            }

            // Determine update mode: operators, default $set, or replacement
            Map<String, Object> updateSpec = null;
            boolean useOperators = false;
            Map<String, Object> replacementMap = null;

            if (updateData instanceof String) {
                // Base64 BSON - full replacement
                useOperators = false;
            } else if (updateData instanceof Map) {
                Map<String, Object> rawSpec = (Map<String, Object>) updateData;
                if (UpdateOperators.hasOperators(rawSpec)) {
                    // If $replace is provided, treat as full replacement
                    if (rawSpec.containsKey("$replace")) {
                        Object rep = rawSpec.get("$replace");
                        if (rep instanceof Map) {
                            replacementMap = (Map<String, Object>) rep;
                            useOperators = false;
                        } else if (rep instanceof String) {
                            // also allow base64 under $replace
                            updateData = rep;
                            useOperators = false;
                        } else {
                            return ResponseUtils.createErrorResponse("Invalid $replace format");
                        }
                    } else {
                        updateSpec = rawSpec;
                        useOperators = true;
                    }
                } else {
                    // No operators -> default to $set
                    updateSpec = new HashMap<>();
                    updateSpec.put("$set", rawSpec);
                    useOperators = true;
                }
            } else {
                return ResponseUtils.createErrorResponse("Invalid update format");
            }

            log.info("Updating one document in collection: {} with filter: {}", collectionName, filter);

            // Check if database exists
            File databaseFolder = new File(BASE_PATH, databaseId);
            if (!databaseFolder.exists()) {
                return ResponseUtils.createErrorResponse("Database does not exist");
            }

            File collectionsFolder = new File(databaseFolder, "Collections");
            File collectionFile = new File(collectionsFolder, collectionName + ".bin");

            if (!collectionFile.exists()) {
                return ResponseUtils.createSuccessResponse("Collection does not exist", Map.of(
                        "matchedCount", 0,
                        "modifiedCount", 0
                ));
            }

            // ✅ Collection-level write lock
            String lockKey = collectionFile.getAbsolutePath();
            LockManager.acquireWriteLock(lockKey);

            try {
                // ✅ Replay WAL if exists
                WALManager.replayWAL(collectionFile);

                // ✅ Load index
                Map<String, Long> index = IndexManager.loadIndex(collectionFile);

                // Prepare new BSON data
                byte[] newBsonData = null;

                String matchedDocId = null;
                long matchedOffset = -1;
                int matchedDocIdLen = 0;
                int matchedBsonLen = 0;
                byte[] matchedBsonData = null; // Store for operator updates

                // ✅ Check if filter is _id-only (O(1) optimization)
                if (isIdOnlyFilter(filter)) {
                    String targetId = extractSingleId(filter);
                    if (targetId != null && index.containsKey(targetId)) {
                        matchedDocId = targetId;
                        matchedOffset = index.get(targetId);

                        // Read doc metadata
                        try (RandomAccessFile raf = new RandomAccessFile(collectionFile, "r")) {
                            raf.seek(matchedOffset);
                            byte[] docIdLenBytes = new byte[4];
                            raf.readFully(docIdLenBytes);
                            matchedDocIdLen = BSONUtils.bytesToInt(docIdLenBytes, 0);
                            raf.skipBytes(matchedDocIdLen);

                            byte[] bsonLenBytes = new byte[4];
                            raf.readFully(bsonLenBytes);
                            matchedBsonLen = BSONUtils.bytesToInt(bsonLenBytes, 0);
                            // Always read BSON data (needed for operator updates)
                            matchedBsonData = new byte[matchedBsonLen];
                            raf.readFully(matchedBsonData);
                        }

                        log.info("Used index optimization: O(1) lookup for _id={}", targetId);
                    }

                } else {
                    // ✅ Streaming scan (no full file in memory)
                    try (RandomAccessFile raf = new RandomAccessFile(collectionFile, "r")) {
                        long fileLength = raf.length();

                        while (raf.getFilePointer() < fileLength) {
                            long docStartOffset = raf.getFilePointer();

                            // Read document ID
                            byte[] docIdLenBytes = new byte[4];
                            int read = raf.read(docIdLenBytes);
                            if (read != 4) {
                                break;
                            }

                            int docIdLen = BSONUtils.bytesToInt(docIdLenBytes, 0);
                            byte[] docIdBytes = new byte[docIdLen];
                            raf.readFully(docIdBytes);
                            String docId = new String(docIdBytes, "UTF-8");

                            // Read BSON
                            byte[] bsonLenBytes = new byte[4];
                            raf.readFully(bsonLenBytes);
                            int bsonLen = BSONUtils.bytesToInt(bsonLenBytes, 0);

                            byte[] bsonData = new byte[bsonLen];
                            raf.readFully(bsonData);

                            // Check if matches filter
                            if (BSONUtils.matchesFilterWithOperators(bsonData, docId, filter)) {
                                matchedDocId = docId;
                                matchedOffset = docStartOffset;
                                matchedDocIdLen = docIdLen;
                                matchedBsonLen = bsonLen;
                                matchedBsonData = bsonData; // Store for operator updates
                                break; // First match only
                            }
                        }
                    }
                }

                if (matchedDocId == null) {
                    return ResponseUtils.createSuccessResponse("No matching document found", Map.of(
                            "matchedCount", 0,
                            "modifiedCount", 0
                    ));
                }

                // Apply update operators or full replacement
                if (useOperators) {
                    // Operator-based update
                    log.info("DEBUG: matchedBsonData length={}, updateSpec={}", matchedBsonData.length, updateSpec);
                    newBsonData = UpdateOperators.applyUpdateOperators(matchedBsonData, updateSpec);
                    log.info("DEBUG: newBsonData length={}", newBsonData.length);
                    log.info("Applied update operators: {}", (updateSpec != null ? updateSpec.keySet() : Collections.emptySet()));
                } else {
                    // Full replacement
                    if (updateData instanceof String) {
                        newBsonData = Base64.getDecoder().decode((String) updateData);
                    } else if (replacementMap != null) {
                        newBsonData = BSONUtils.mapToBson(replacementMap);
                    } else if (updateData instanceof Map) {
                        // Convert Map to BSON
                        newBsonData = BSONUtils.mapToBson((Map<String, Object>) updateData);
                    } else {
                        return ResponseUtils.createErrorResponse("Invalid update format");
                    }
                }

                // Found matching document - determine final _id
                String newDocId;
                if (useOperators) {
                    // If operators include $set with _id, use it; otherwise keep existing
                    String candidateId = null;
                    if (updateSpec != null && updateSpec.containsKey("$set")) {
                        Object setObj = updateSpec.get("$set");
                        if (setObj instanceof Map) {
                            Object idVal = ((Map<?, ?>) setObj).get("_id");
                            if (idVal instanceof String) {
                                candidateId = (String) idVal;
                            }
                        }
                    }
                    newDocId = (candidateId != null ? candidateId : matchedDocId);
                } else {
                    // Replacement path: try to read _id from BSON; fallback to existing
                    String extracted = BSONUtils.extractIdFromBSON(newBsonData);
                    newDocId = (extracted != null ? extracted : matchedDocId);
                }

                // Check if _id changed and new one exists
                if (!newDocId.equals(matchedDocId) && IndexManager.exists(index, newDocId)) {
                    return ResponseUtils.createErrorResponse("E11000 duplicate key error: cannot change _id to '" + newDocId + "' (already exists)");
                }

                byte[] newDocIdBytes = newDocId.getBytes("UTF-8");
                int newDocSize = 4 + newDocIdBytes.length + 4 + newBsonData.length;
                int oldDocSize = 4 + matchedDocIdLen + 4 + matchedBsonLen;

                // ✅ Log to WAL
                WALManager.logOperation(collectionFile,
                        new WALManager.WALEntry(WALManager.Operation.UPDATE,
                                newDocId, matchedOffset, newBsonData.length));

                // ✅ Strategy: in-place vs rebuild
                if (newDocSize == oldDocSize) {
                    // Same size - in-place update
                    try (RandomAccessFile raf = new RandomAccessFile(collectionFile, "rw")) {
                        raf.seek(matchedOffset);
                        raf.write(BSONUtils.intToBytes(newDocIdBytes.length));
                        raf.write(newDocIdBytes);
                        raf.write(BSONUtils.intToBytes(newBsonData.length));
                        raf.write(newBsonData);
                    }

                    log.info("In-place update for _id={}", newDocId);

                } else {
                    // Different size - rebuild file (streaming)
                    File tempFile = new File(collectionFile.getParent(), collectionName + ".tmp");
                    Map<String, Long> newIndex = new HashMap<>();

                    try (RandomAccessFile sourceRaf = new RandomAccessFile(collectionFile, "r"); RandomAccessFile destRaf = new RandomAccessFile(tempFile, "rw")) {

                        long fileLength = sourceRaf.length();
                        long newOffset = 0;

                        while (sourceRaf.getFilePointer() < fileLength) {
                            long currentOffset = sourceRaf.getFilePointer();

                            // Read doc header (robust against partial/corrupt tails)
                            byte[] docIdLenBytes = new byte[4];
                            int read = sourceRaf.read(docIdLenBytes);
                            if (read != 4) {
                                break;
                            }

                            int docIdLen = BSONUtils.bytesToInt(docIdLenBytes, 0);
                            long remain = fileLength - sourceRaf.getFilePointer();
                            if (docIdLen < 0 || remain < docIdLen + 4) {
                                // Not enough bytes to read docId + bsonLen
                                break;
                            }
                            byte[] docIdBytes = new byte[docIdLen];
                            sourceRaf.readFully(docIdBytes);
                            String docId = new String(docIdBytes, "UTF-8");

                            byte[] bsonLenBytes = new byte[4];
                            sourceRaf.readFully(bsonLenBytes);
                            int bsonLen = BSONUtils.bytesToInt(bsonLenBytes, 0);
                            // Ensure enough bytes remain for BSON payload
                            remain = fileLength - sourceRaf.getFilePointer();
                            if (bsonLen < 0 || remain < bsonLen) {
                                break;
                            }
                            byte[] bsonData = new byte[bsonLen];
                            sourceRaf.readFully(bsonData);

                            if (currentOffset == matchedOffset) {
                                // Write updated doc
                                destRaf.write(BSONUtils.intToBytes(newDocIdBytes.length));
                                destRaf.write(newDocIdBytes);
                                destRaf.write(BSONUtils.intToBytes(newBsonData.length));
                                destRaf.write(newBsonData);

                                newIndex.put(newDocId, newOffset);
                                newOffset += newDocSize;

                            } else {
                                // Copy unchanged doc
                                destRaf.write(docIdLenBytes);
                                destRaf.write(docIdBytes);
                                destRaf.write(bsonLenBytes);
                                destRaf.write(bsonData);

                                newIndex.put(docId, newOffset);
                                newOffset += 4 + docIdLen + 4 + bsonLen;
                            }
                        }
                    }

                    // Replace original file (files now closed)
                    Files.delete(collectionFile.toPath());
                    Files.move(tempFile.toPath(), collectionFile.toPath(), StandardCopyOption.ATOMIC_MOVE);
                    index = newIndex;

                    log.info("Rebuilt file for size change, _id={}", newDocId);
                }

                // Update _id in index if changed
                if (!newDocId.equals(matchedDocId)) {
                    index.remove(matchedDocId);
                    index.put(newDocId, matchedOffset);
                }

                // Save index
                IndexManager.saveIndex(IndexManager.getIndexFile(collectionFile), index);

                // ✅ Clear WAL
                WALManager.clearWAL(collectionFile);

                log.info("Updated document: {} -> {}", matchedDocId, newDocId);

                return ResponseUtils.createSuccessResponse("Document updated", Map.of(
                        "matchedCount", 1,
                        "modifiedCount", 1,
                        "documentId", newDocId
                ));

            } finally {
                LockManager.releaseWriteLock(lockKey);
            }

        } catch (Exception e) {
            log.error("Error updating document: {}", e.getMessage(), e);
            return ResponseUtils.createErrorResponse(e.getMessage());
        }
    }

    private boolean isIdOnlyFilter(Map<String, Object> filter) {
        if (filter == null || filter.isEmpty()) {
            return false;
        }
        return filter.size() == 1 && filter.containsKey("_id");
    }

    private String extractSingleId(Map<String, Object> filter) {
        Object idValue = filter.get("_id");
        if (idValue instanceof String) {
            return (String) idValue;
        }
        return null;
    }
}
