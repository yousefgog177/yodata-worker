package com.y0data.worker.events;

import com.y0data.worker.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.RandomAccessFile;
import java.util.*;

@Component
public class UPDATE_MANY {

    private static final Logger log = LoggerFactory.getLogger(UPDATE_MANY.class);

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

            log.info("Updating many documents in collection: {} with filter: {}", collectionName, filter);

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

                // Note: For operator-based updates with streaming, we handle per-doc in rebuild phase
                // For now, operators work best with in-place updates (same size)
                // ✅ Check if filter is _id-based (O(1) optimization)
                List<DocumentInfo> matchingDocs = new ArrayList<>();

                if (isIdOnlyFilter(filter)) {
                    // ✅ O(1) index lookup for _id filters
                    List<String> targetIds = extractIdsFromFilter(filter);

                    try (RandomAccessFile raf = new RandomAccessFile(collectionFile, "r")) {
                        for (String targetId : targetIds) {
                            Long offset = index.get(targetId);
                            if (offset != null) {
                                raf.seek(offset);

                                // Read document size
                                byte[] docIdLenBytes = new byte[4];
                                int read = raf.read(docIdLenBytes);
                                if (read != 4) {
                                    break;
                                }
                                int docIdLen = BSONUtils.bytesToInt(docIdLenBytes, 0);
                                long remain = raf.length() - raf.getFilePointer();
                                if (docIdLen < 0 || remain < docIdLen + 4) {
                                    break;
                                }
                                byte[] docIdBytes = new byte[docIdLen];
                                raf.readFully(docIdBytes);

                                byte[] bsonLenBytes = new byte[4];
                                raf.readFully(bsonLenBytes);
                                int bsonLen = BSONUtils.bytesToInt(bsonLenBytes, 0);
                                remain = raf.length() - raf.getFilePointer();
                                if (bsonLen < 0 || remain < bsonLen) {
                                    break;
                                }

                                int totalSize = 4 + docIdLen + 4 + bsonLen;
                                matchingDocs.add(new DocumentInfo(targetId, offset, totalSize, bsonLen));
                            }
                        }
                    }

                    log.info("Used index optimization: found {} docs via O(1) lookup", matchingDocs.size());

                } else {
                    // ✅ Streaming scan (no full file in memory)
                    try (RandomAccessFile raf = new RandomAccessFile(collectionFile, "r")) {
                        long fileLength = raf.length();
                        long currentOffset = 0;

                        while (currentOffset < fileLength) {
                            long docStartOffset = currentOffset;

                            // Read document ID
                            byte[] docIdLenBytes = new byte[4];
                            int read = raf.read(docIdLenBytes);
                            if (read != 4) {
                                break;
                            }

                            int docIdLen = BSONUtils.bytesToInt(docIdLenBytes, 0);
                            long remain = fileLength - raf.getFilePointer();
                            if (docIdLen < 0 || remain < docIdLen + 4) {
                                break;
                            }
                            byte[] docIdBytes = new byte[docIdLen];
                            raf.readFully(docIdBytes);
                            String docId = new String(docIdBytes, "UTF-8");

                            // Read BSON length
                            byte[] bsonLenBytes = new byte[4];
                            raf.readFully(bsonLenBytes);
                            int bsonLen = BSONUtils.bytesToInt(bsonLenBytes, 0);

                            // Read BSON data
                            remain = fileLength - raf.getFilePointer();
                            if (bsonLen < 0 || remain < bsonLen) {
                                break;
                            }
                            byte[] bsonData = new byte[bsonLen];
                            raf.readFully(bsonData);

                            // Check if matches filter
                            if (BSONUtils.matchesFilterWithOperators(bsonData, docId, filter)) {
                                int totalSize = 4 + docIdLen + 4 + bsonLen;
                                matchingDocs.add(new DocumentInfo(docId, docStartOffset, totalSize, bsonLen));
                            }

                            currentOffset = raf.getFilePointer();
                        }
                    }

                    log.info("Streaming scan: found {} matching docs", matchingDocs.size());
                }

                if (matchingDocs.isEmpty()) {
                    return ResponseUtils.createSuccessResponse("No matching documents", Map.of(
                            "matchedCount", 0,
                            "modifiedCount", 0
                    ));
                }

                log.info("Found {} matching documents to update", matchingDocs.size());

                // ✅ Prepare update data
                Map<String, byte[]> updatedBsonCache = new HashMap<>();

                if (useOperators) {
                    // Apply operators to each matched doc
                    log.info("Applying operators: {}", (updateSpec != null ? updateSpec.keySet() : Collections.emptySet()));
                    try (RandomAccessFile raf = new RandomAccessFile(collectionFile, "r")) {
                        for (DocumentInfo docInfo : matchingDocs) {
                            // Read existing BSON
                            long headerOffset = docInfo.offset + 4 + docInfo.id.getBytes("UTF-8").length + 4;
                            raf.seek(headerOffset);
                            long remain = raf.length() - headerOffset;
                            if (docInfo.oldBsonLen < 0 || remain < docInfo.oldBsonLen) {
                                // Skip corrupted/partial doc
                                continue;
                            }
                            byte[] existingBson = new byte[docInfo.oldBsonLen];
                            raf.readFully(existingBson);

                            // Apply operators
                            byte[] newBson = UpdateOperators.applyUpdateOperators(existingBson, updateSpec);
                            updatedBsonCache.put(docInfo.id, newBson);
                        }
                    }
                } else {
                    // Full replacement
                    byte[] replacementBson;
                    if (updateData instanceof String) {
                        replacementBson = Base64.getDecoder().decode((String) updateData);
                    } else if (replacementMap != null) {
                        replacementBson = BSONUtils.mapToBson(replacementMap);
                    } else if (updateData instanceof Map) {
                        replacementBson = BSONUtils.mapToBson((Map<String, Object>) updateData);
                    } else {
                        return ResponseUtils.createErrorResponse("Invalid update format");
                    }

                    for (DocumentInfo docInfo : matchingDocs) {
                        updatedBsonCache.put(docInfo.id, replacementBson);
                    }
                }

                // ✅ Smart strategy: check if all updates have same size as original
                boolean canUpdateInPlace = true;
                for (DocumentInfo docInfo : matchingDocs) {
                    byte[] newBson = updatedBsonCache.get(docInfo.id);
                    if (newBson.length != docInfo.oldBsonLen) {
                        canUpdateInPlace = false;
                        break;
                    }
                }

                int modifiedCount = 0;

                if (canUpdateInPlace) {
                    // ✅ Strategy 1: In-place updates (same size)
                    log.info("Using in-place update strategy for {} docs", matchingDocs.size());

                    try (RandomAccessFile raf = new RandomAccessFile(collectionFile, "rw")) {
                        for (DocumentInfo docInfo : matchingDocs) {
                            byte[] newBsonData = updatedBsonCache.get(docInfo.id);

                            // Log to WAL
                            WALManager.logOperation(collectionFile,
                                    new WALManager.WALEntry(WALManager.Operation.UPDATE,
                                            docInfo.id, docInfo.offset, newBsonData.length));

                            // Seek to BSON data position
                            long bsonOffset = docInfo.offset + 4 + docInfo.id.getBytes("UTF-8").length + 4;
                            raf.seek(bsonOffset);

                            // Overwrite BSON data
                            raf.write(newBsonData);
                            modifiedCount++;
                        }
                    }

                } else {
                    // ✅ Strategy 2: Rebuild file (streaming copy, no full file in memory)
                    log.info("Using rebuild strategy for {} docs", matchingDocs.size());

                    // Log all updates to WAL
                    for (DocumentInfo doc : matchingDocs) {
                        byte[] newBsonData = updatedBsonCache.get(doc.id);
                        WALManager.logOperation(collectionFile,
                                new WALManager.WALEntry(WALManager.Operation.UPDATE,
                                        doc.id, doc.offset, newBsonData.length));
                    }

                    File tempFile = new File(collectionFile.getParent(), collectionName + ".tmp");
                    Map<String, Long> newIndex = new HashMap<>();

                    // Sort by offset for sequential reading
                    matchingDocs.sort(Comparator.comparingLong(d -> d.offset));
                    Set<Long> updateOffsets = new HashSet<>();
                    for (DocumentInfo doc : matchingDocs) {
                        updateOffsets.add(doc.offset);
                    }

                    try (RandomAccessFile sourceRaf = new RandomAccessFile(collectionFile, "r"); RandomAccessFile destRaf = new RandomAccessFile(tempFile, "rw")) {

                        long fileLength = sourceRaf.length();
                        long newOffset = 0;

                        while (sourceRaf.getFilePointer() < fileLength) {
                            long currentOffset = sourceRaf.getFilePointer();

                            // Read document header
                            byte[] docIdLenBytes = new byte[4];
                            int read = sourceRaf.read(docIdLenBytes);
                            if (read != 4) {
                                break;
                            }

                            int docIdLen = BSONUtils.bytesToInt(docIdLenBytes, 0);
                            long remain = fileLength - sourceRaf.getFilePointer();
                            if (docIdLen < 0 || remain < docIdLen + 4) {
                                break;
                            }
                            byte[] docIdBytes = new byte[docIdLen];
                            sourceRaf.readFully(docIdBytes);
                            String docId = new String(docIdBytes, "UTF-8");

                            byte[] bsonLenBytes = new byte[4];
                            sourceRaf.readFully(bsonLenBytes);
                            int oldBsonLen = BSONUtils.bytesToInt(bsonLenBytes, 0);
                            remain = fileLength - sourceRaf.getFilePointer();
                            if (oldBsonLen < 0 || remain < oldBsonLen) {
                                break;
                            }

                            // Check if this doc needs update
                            if (updateOffsets.contains(currentOffset)) {
                                byte[] newBsonData = updatedBsonCache.get(docId);

                                // Write updated doc
                                destRaf.write(docIdLenBytes);
                                destRaf.write(docIdBytes);
                                destRaf.write(BSONUtils.intToBytes(newBsonData.length));
                                destRaf.write(newBsonData);

                                newIndex.put(docId, newOffset);
                                newOffset += 4 + docIdLen + 4 + newBsonData.length;

                                // Skip old BSON data
                                sourceRaf.skipBytes(oldBsonLen);
                                modifiedCount++;

                            } else {
                                // Copy unchanged doc
                                byte[] oldBsonData = new byte[oldBsonLen];
                                sourceRaf.readFully(oldBsonData);

                                destRaf.write(docIdLenBytes);
                                destRaf.write(docIdBytes);
                                destRaf.write(bsonLenBytes);
                                destRaf.write(oldBsonData);

                                newIndex.put(docId, newOffset);
                                newOffset += 4 + docIdLen + 4 + oldBsonLen;
                            }
                        }
                    }

                    // Replace original file
                    collectionFile.delete();
                    tempFile.renameTo(collectionFile);
                    index = newIndex;
                }

                // Save index
                IndexManager.saveIndex(IndexManager.getIndexFile(collectionFile), index);

                // ✅ Clear WAL
                WALManager.clearWAL(collectionFile);

                log.info("Updated {} documents", modifiedCount);

                return ResponseUtils.createSuccessResponse("Documents updated", Map.of(
                        "matchedCount", matchingDocs.size(),
                        "modifiedCount", modifiedCount
                ));

            } finally {
                LockManager.releaseWriteLock(lockKey);
            }

        } catch (Exception e) {
            log.error("Error updating documents: {}", e.getMessage(), e);
            return ResponseUtils.createErrorResponse(e.getMessage());
        }
    }

    /**
     * ✅ Check if filter is only on _id field (enables O(1) index lookup)
     */
    private boolean isIdOnlyFilter(Map<String, Object> filter) {
        if (filter == null || filter.isEmpty()) {
            return false;
        }

        // Check if only _id field
        if (filter.size() == 1 && filter.containsKey("_id")) {
            return true;
        }

        return false;
    }

    /**
     * ✅ Extract _id values from filter
     */
    private List<String> extractIdsFromFilter(Map<String, Object> filter) {
        List<String> ids = new ArrayList<>();
        Object idValue = filter.get("_id");

        if (idValue instanceof String) {
            ids.add((String) idValue);
        } else if (idValue instanceof Map) {
            Map<String, Object> idFilter = (Map<String, Object>) idValue;
            // Handle $in operator
            if (idFilter.containsKey("$in") && idFilter.get("$in") instanceof List) {
                List<?> inList = (List<?>) idFilter.get("$in");
                for (Object val : inList) {
                    if (val instanceof String) {
                        ids.add((String) val);
                    }
                }
            }
        }

        return ids;
    }

    /**
     * ✅ Check if we can do in-place updates (all same size)
     */
    private boolean canDoInPlaceUpdate(List<DocumentInfo> docs, int newBsonLen) {
        for (DocumentInfo doc : docs) {
            if (doc.oldBsonLen != newBsonLen) {
                return false;
            }
        }
        return true;
    }

    private static class DocumentInfo {

        String id;
        long offset;
        int size;
        int oldBsonLen;

        DocumentInfo(String id, long offset, int size, int oldBsonLen) {
            this.id = id;
            this.offset = offset;
            this.size = size;
            this.oldBsonLen = oldBsonLen;
        }
    }
}
