package com.y0data.worker.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.Map;

/**
 * Index Manager for _id uniqueness checks Format: HashMap<_id, file_offset>
 * serialized to .idx file O(1) lookup instead of O(n) full file scan
 */
public class IndexManager {

    private static final Logger log = LoggerFactory.getLogger(IndexManager.class);

    /**
     * Load index from .idx file Returns Map<_id, offset> for O(1) duplicate
     * checking
     */
    public static Map<String, Long> loadIndex(File collectionFile) {
        File indexFile = getIndexFile(collectionFile);
        Map<String, Long> index = new HashMap<>();

        if (!indexFile.exists()) {
            // Build index from collection file if .idx doesn't exist
            log.info("Index file not found, building from collection: {}", collectionFile.getName());
            index = rebuildIndex(collectionFile);
            saveIndex(indexFile, index);
            return index;
        }

        try (ObjectInputStream ois = new ObjectInputStream(new FileInputStream(indexFile))) {
            index = (Map<String, Long>) ois.readObject();
            log.debug("Loaded index with {} entries", index.size());
        } catch (Exception e) {
            log.warn("Failed to load index, rebuilding: {}", e.getMessage());
            index = rebuildIndex(collectionFile);
            saveIndex(indexFile, index);
        }

        return index;
    }

    /**
     * Save index to .idx file
     */
    public static void saveIndex(File indexFile, Map<String, Long> index) {
        try (ObjectOutputStream oos = new ObjectOutputStream(new FileOutputStream(indexFile))) {
            oos.writeObject(index);
            log.debug("Saved index with {} entries", index.size());
        } catch (Exception e) {
            log.error("Failed to save index: {}", e.getMessage());
        }
    }

    /**
     * Get index file for collection collection.bin -> collection._id.idx
     */
    public static File getIndexFile(File collectionFile) {
        String name = collectionFile.getName().replace(".bin", "._id.idx");
        return new File(collectionFile.getParent(), name);
    }

    /**
     * Rebuild index by scanning collection file Only called when .idx is
     * missing/corrupted
     */
    public static Map<String, Long> rebuildIndex(File collectionFile) {
        Map<String, Long> index = new HashMap<>();

        if (!collectionFile.exists() || collectionFile.length() == 0) {
            return index;
        }

        try (FileInputStream fis = new FileInputStream(collectionFile)) {
            byte[] fileData = fis.readAllBytes();
            long offset = 0;

            while (offset < fileData.length) {
                long docStartOffset = offset;

                // Read document ID length
                if (offset + 4 > fileData.length) {
                    break;
                }
                int docIdLen = BSONUtils.bytesToInt(fileData, (int) offset);
                offset += 4;

                // Read document ID
                if (offset + docIdLen > fileData.length) {
                    break;
                }
                String docId = new String(fileData, (int) offset, docIdLen, "UTF-8");
                offset += docIdLen;

                // Read BSON length
                if (offset + 4 > fileData.length) {
                    break;
                }
                int bsonLen = BSONUtils.bytesToInt(fileData, (int) offset);
                offset += 4;

                // Skip BSON data
                offset += bsonLen;

                // Add to index
                index.put(docId, docStartOffset);
            }

            log.info("Rebuilt index with {} entries", index.size());

        } catch (Exception e) {
            log.error("Failed to rebuild index: {}", e.getMessage());
        }

        return index;
    }

    /**
     * Check if _id exists in index (O(1))
     */
    public static boolean exists(Map<String, Long> index, String documentId) {
        return index.containsKey(documentId);
    }

    /**
     * Add entry to index
     */
    public static void addToIndex(Map<String, Long> index, String documentId, long offset) {
        index.put(documentId, offset);
    }

    /**
     * Delete index file (for testing/cleanup)
     */
    public static void deleteIndex(File collectionFile) {
        File indexFile = getIndexFile(collectionFile);
        if (indexFile.exists()) {
            indexFile.delete();
            log.info("Deleted index file: {}", indexFile.getName());
        }
    }
}
