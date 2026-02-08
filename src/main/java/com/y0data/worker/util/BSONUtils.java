package com.y0data.worker.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.security.SecureRandom;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

public class BSONUtils {

    private static final Logger log = LoggerFactory.getLogger(BSONUtils.class);

    // BSON Type Codes
    public static final int TYPE_DOUBLE = 0x01;
    public static final int TYPE_STRING = 0x02;
    public static final int TYPE_OBJECT = 0x03;
    public static final int TYPE_ARRAY = 0x04;
    public static final int TYPE_BINARY = 0x05;
    public static final int TYPE_UNDEFINED = 0x06;
    public static final int TYPE_BOOL = 0x08;
    public static final int TYPE_DATE = 0x09;
    public static final int TYPE_NULL = 0x0A;
    public static final int TYPE_INT32 = 0x10;
    public static final int TYPE_INT64 = 0x12;

    // For MongoDB-style ObjectID generation
    private static final AtomicInteger counter = new AtomicInteger(new SecureRandom().nextInt());
    private static final byte[] machineId = new byte[5];

    static {
        new SecureRandom().nextBytes(machineId);
    }

    /**
     * Convert 4 bytes to int (little-endian)
     */
    public static int bytesToInt(byte[] data, int offset) {
        return (data[offset] & 0xFF)
                | ((data[offset + 1] & 0xFF) << 8)
                | ((data[offset + 2] & 0xFF) << 16)
                | ((data[offset + 3] & 0xFF) << 24);
    }

    /**
     * Convert int to 4 bytes (little-endian)
     */
    public static byte[] intToBytes(int value) {
        return new byte[]{
            (byte) (value & 0xFF),
            (byte) ((value >> 8) & 0xFF),
            (byte) ((value >> 16) & 0xFF),
            (byte) ((value >> 24) & 0xFF)
        };
    }

    /**
     * Convert 8 bytes to double (little-endian)
     */
    public static double bytesToDouble(byte[] data, int offset) {
        long bits = (data[offset] & 0xFFL)
                | ((data[offset + 1] & 0xFFL) << 8)
                | ((data[offset + 2] & 0xFFL) << 16)
                | ((data[offset + 3] & 0xFFL) << 24)
                | ((data[offset + 4] & 0xFFL) << 32)
                | ((data[offset + 5] & 0xFFL) << 40)
                | ((data[offset + 6] & 0xFFL) << 48)
                | ((data[offset + 7] & 0xFFL) << 56);
        return Double.longBitsToDouble(bits);
    }

    /**
     * Convert long to 8 bytes (little-endian)
     */
    public static byte[] longToBytes(long value) {
        return new byte[]{
            (byte) (value & 0xFF),
            (byte) ((value >> 8) & 0xFF),
            (byte) ((value >> 16) & 0xFF),
            (byte) ((value >> 24) & 0xFF),
            (byte) ((value >> 32) & 0xFF),
            (byte) ((value >> 40) & 0xFF),
            (byte) ((value >> 48) & 0xFF),
            (byte) ((value >> 56) & 0xFF)
        };
    }

    /**
     * Convert 8 bytes to long (little-endian)
     */
    public static long bytesToLong(byte[] data, int offset) {
        return (data[offset] & 0xFFL)
                | ((data[offset + 1] & 0xFFL) << 8)
                | ((data[offset + 2] & 0xFFL) << 16)
                | ((data[offset + 3] & 0xFFL) << 24)
                | ((data[offset + 4] & 0xFFL) << 32)
                | ((data[offset + 5] & 0xFFL) << 40)
                | ((data[offset + 6] & 0xFFL) << 48)
                | ((data[offset + 7] & 0xFFL) << 56);
    }

    /**
     * Convert double to 8 bytes (little-endian)
     */
    public static byte[] doubleToBytes(double value) {
        long bits = Double.doubleToLongBits(value);
        return longToBytes(bits);
    }

    /**
     * Skip a BSON value based on its type
     */
    public static int skipValue(byte[] data, int offset, int type) {
        switch (type) {
            case TYPE_DOUBLE:
            case TYPE_DATE:
            case TYPE_INT64:
                return offset + 8;
            case TYPE_STRING:
                int strLen = bytesToInt(data, offset);
                return offset + 4 + strLen;
            case TYPE_OBJECT:
            case TYPE_ARRAY:
                int objLen = bytesToInt(data, offset);
                return offset + 4 + objLen;
            case TYPE_BINARY:
                int binLen = bytesToInt(data, offset);
                return offset + 4 + binLen;
            case TYPE_UNDEFINED:
            case TYPE_NULL:
                return offset;
            case TYPE_BOOL:
                return offset + 1;
            case TYPE_INT32:
                return offset + 4;
            default:
                return offset;
        }
    }

    /**
     * Extract _id field from BSON data
     *
     * @return _id value or null if not found
     */
    public static String extractIdFromBSON(byte[] bsonData) {
        try {
            Map<String, Object> doc = bsonToMap(bsonData);
            Object id = doc.get("_id");
            return id != null ? String.valueOf(id) : null;
        } catch (Exception e) {
            log.warn("Failed to extract _id from BSON: {}", e.getMessage());
            return null;
        }
    }

    /**
     * Extract a field value from BSON data
     *
     * @return field value or null if not found
     */
    public static Object extractFieldFromBSON(byte[] bsonData, String fieldName) {
        try {
            Map<String, Object> doc = bsonToMap(bsonData);
            return doc.get(fieldName);
        } catch (Exception e) {
            log.warn("Error extracting field {}: {}", fieldName, e.getMessage());
            return null;
        }
    }

    /**
     * Format: 4 bytes timestamp + 5 bytes machine + 3 bytes counter = 24 hex
     * chars
     */
    public static String generateObjectId() {
        byte[] objectId = new byte[12];

        // 4 bytes timestamp (seconds since epoch)
        int timestamp = (int) (System.currentTimeMillis() / 1000);
        objectId[0] = (byte) (timestamp >> 24);
        objectId[1] = (byte) (timestamp >> 16);
        objectId[2] = (byte) (timestamp >> 8);
        objectId[3] = (byte) timestamp;

        // 5 bytes machine/process identifier
        System.arraycopy(machineId, 0, objectId, 4, 5);

        // 3 bytes counter
        int count = counter.getAndIncrement();
        objectId[9] = (byte) (count >> 16);
        objectId[10] = (byte) (count >> 8);
        objectId[11] = (byte) count;

        // Convert to hex string
        StringBuilder sb = new StringBuilder(24);
        for (byte b : objectId) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }

    /**
     * Extract _id from BSON or generate new ObjectID
     */
    public static String extractOrGenerateId(byte[] bsonData) {
        String id = extractIdFromBSON(bsonData);
        return id != null ? id : generateObjectId();
    }

    /**
     * Check if two values match (for filtering)
     */
    public static boolean matchesValue(Object docValue, Object filterValue) {
        if (docValue == null && filterValue == null) {
            return true;
        }
        if (docValue == null || filterValue == null) {
            return false;
        }

        // Handle numeric comparison
        if (docValue instanceof Number && filterValue instanceof Number) {
            return ((Number) docValue).doubleValue() == ((Number) filterValue).doubleValue();
        }

        return docValue.toString().equals(filterValue.toString());
    }

    /**
     * Check if document with given _id already exists in collection (unique
     * index enforcement)
     */
    public static boolean documentExists(java.io.File collectionFile, String documentId) {
        try (java.io.FileInputStream fis = new java.io.FileInputStream(collectionFile)) {
            byte[] fileData = fis.readAllBytes();

            if (fileData.length == 0) {
                return false;
            }

            int offset = 0;
            while (offset < fileData.length) {
                // Read document ID length
                if (offset + 4 > fileData.length) {
                    break;
                }
                int docIdLength = bytesToInt(fileData, offset);
                offset += 4;

                // Read document ID
                if (offset + docIdLength > fileData.length) {
                    break;
                }
                String docId = new String(fileData, offset, docIdLength, "UTF-8");
                offset += docIdLength;

                // Check if this is the document we're looking for
                if (docId.equals(documentId)) {
                    return true;
                }

                // Read BSON data length
                if (offset + 4 > fileData.length) {
                    break;
                }
                int bsonLength = bytesToInt(fileData, offset);
                offset += 4;

                // Skip BSON data
                offset += bsonLength;
            }

            return false;
        } catch (Exception e) {
            log.error("Error checking document existence: {}", e.getMessage());
            return false;
        }
    }

    /**
     * Check if document matches filter with operator support Supports: $gt,
     * $gte, $lt, $lte, $in operators
     */
    public static boolean matchesFilterWithOperators(byte[] bsonData, String docId, Map<String, Object> filter) {
        if (filter == null || filter.isEmpty()) {
            return true; // No filter = match all
        }

        try {
            for (Map.Entry<String, Object> entry : filter.entrySet()) {
                String fieldName = entry.getKey();
                Object filterValue = entry.getValue();

                // Handle _id specially
                Object docValue;
                if ("_id".equals(fieldName)) {
                    docValue = docId;
                } else {
                    // Extract field value from BSON
                    docValue = extractFieldFromBSON(bsonData, fieldName);
                }

                // Handle operator filters
                if (filterValue instanceof java.util.Map) {
                    java.util.Map<String, Object> operators = (java.util.Map<String, Object>) filterValue;

                    for (java.util.Map.Entry<String, Object> op : operators.entrySet()) {
                        String operator = op.getKey();
                        Object operand = op.getValue();

                        if (!matchesOperator(docValue, operator, operand)) {
                            return false;
                        }
                    }
                } else {
                    // Simple equality check
                    if (!matchesValue(docValue, filterValue)) {
                        return false;
                    }
                }
            }
            return true;

        } catch (Exception e) {
            log.warn("Error matching filter: {}", e.getMessage());
            return false;
        }
    }

    /**
     * Match operators: $gt, $gte, $lt, $lte, $in
     */
    public static boolean matchesOperator(Object docValue, String operator, Object operand) {
        switch (operator) {
            case "$gt":
                return compareValues(docValue, operand) > 0;

            case "$gte":
                return compareValues(docValue, operand) >= 0;

            case "$lt":
                return compareValues(docValue, operand) < 0;

            case "$lte":
                return compareValues(docValue, operand) <= 0;

            case "$in":
                if (operand instanceof java.util.List) {
                    java.util.List<?> values = (java.util.List<?>) operand;
                    for (Object value : values) {
                        if (matchesValue(docValue, value)) {
                            return true;
                        }
                    }
                }
                return false;

            default:
                log.warn("Unknown operator: {}", operator);
                return false;
        }
    }

    /**
     * Compare two values for ordering operators
     */
    public static int compareValues(Object docValue, Object filterValue) {
        if (docValue == null || filterValue == null) {
            return 0;
        }

        // Handle numeric comparison
        if (docValue instanceof Number && filterValue instanceof Number) {
            double a = ((Number) docValue).doubleValue();
            double b = ((Number) filterValue).doubleValue();
            return Double.compare(a, b);
        }

        // Handle string comparison
        if (docValue instanceof String && filterValue instanceof String) {
            return ((String) docValue).compareTo((String) filterValue);
        }

        // Default: convert to string and compare
        return docValue.toString().compareTo(filterValue.toString());
    }

    /**
     * Convert BSON bytes to Map (for update operators)
     */
    public static Map<String, Object> bsonToMap(byte[] bsonData) throws Exception {
        // Detect format: server (size-prefixed, null-terminated keys) vs client (1-byte keyLen)
        if (bsonData == null || bsonData.length == 0) {
            return new java.util.HashMap<>();
        }
        if (bsonData.length >= 4) {
            int total = bytesToInt(bsonData, 0);
            if (total == bsonData.length) {
                return parseServerToMap(bsonData);
            }
        }
        return parseClientToMap(bsonData);
    }

    private static Map<String, Object> parseServerToMap(byte[] bsonData) throws Exception {
        Map<String, Object> result = new java.util.HashMap<>();
        int offset = 4; // Skip total size
        while (offset < bsonData.length - 1) {
            int type = bsonData[offset] & 0xFF;
            offset++;
            if (type == 0) {
                break; // End
            }            // Field name (null-terminated)
            int nameEnd = offset;
            while (nameEnd < bsonData.length && bsonData[nameEnd] != 0) {
                nameEnd++;
            }
            String fieldName = new String(bsonData, offset, nameEnd - offset, "UTF-8");
            offset = nameEnd + 1;
            Object value = null;
            switch (type) {
                case TYPE_STRING: {
                    int strLen = bytesToInt(bsonData, offset);
                    offset += 4;
                    int payloadLen = Math.max(0, strLen - 1);
                    value = new String(bsonData, offset, payloadLen, "UTF-8");
                    offset += strLen;
                    break;
                }
                case TYPE_INT32:
                    value = bytesToInt(bsonData, offset);
                    offset += 4;
                    break;
                case TYPE_INT64:
                    value = bytesToLong(bsonData, offset);
                    offset += 8;
                    break;
                case TYPE_DOUBLE:
                    value = bytesToDouble(bsonData, offset);
                    offset += 8;
                    break;
                case TYPE_BOOL:
                    value = (bsonData[offset] != 0);
                    offset += 1;
                    break;
                case TYPE_NULL:
                    value = null;
                    break;
                case TYPE_ARRAY:
                case TYPE_OBJECT: {
                    int innerLen = bytesToInt(bsonData, offset);
                    offset += 4;
                    byte[] inner = java.util.Arrays.copyOfRange(bsonData, offset, offset + innerLen);
                    value = parseServerToMap(inner);
                    offset += innerLen;
                    break;
                }
                default:
                    offset = skipValue(bsonData, offset, type);
            }
            if (!fieldName.isEmpty()) {
                result.put(fieldName, value);
            }
        }
        return result;
    }

    private static Map<String, Object> parseClientToMap(byte[] bsonData) throws Exception {
        Map<String, Object> result = new java.util.HashMap<>();
        int offset = 0;
        while (offset < bsonData.length) {
            int type = bsonData[offset++] & 0xFF;
            if (offset >= bsonData.length) {
                break;
            }
            int keyLen = bsonData[offset++] & 0xFF;
            if (offset + keyLen > bsonData.length) {
                break;
            }
            String key = new String(bsonData, offset, keyLen, "UTF-8");
            offset += keyLen;
            Object value = null;
            switch (type) {
                case TYPE_NULL:
                case TYPE_UNDEFINED:
                    value = null;
                    break;
                case TYPE_STRING: {
                    if (offset + 4 > bsonData.length) {
                        break;
                    }
                    int len = bytesToInt(bsonData, offset);
                    offset += 4;
                    if (offset + len > bsonData.length) {
                        break;
                    }
                    value = new String(bsonData, offset, len, "UTF-8");
                    offset += len;
                    break;
                }
                case TYPE_INT32:
                    if (offset + 4 > bsonData.length) {
                        break;
                    }
                    value = bytesToInt(bsonData, offset);
                    offset += 4;
                    break;
                case TYPE_DOUBLE:
                    if (offset + 8 > bsonData.length) {
                        break;
                    }
                    value = bytesToDouble(bsonData, offset);
                    offset += 8;
                    break;
                case TYPE_INT64:
                    if (offset + 8 > bsonData.length) {
                        break;
                    }
                    value = bytesToLong(bsonData, offset);
                    offset += 8;
                    break;
                case TYPE_BOOL:
                    if (offset + 1 > bsonData.length) {
                        break;
                    }
                    value = (bsonData[offset] != 0);
                    offset += 1;
                    break;
                case TYPE_ARRAY:
                case TYPE_OBJECT: {
                    if (offset + 4 > bsonData.length) {
                        break;
                    }
                    int len = bytesToInt(bsonData, offset);
                    offset += 4;
                    // Skip payload for simplicity or parse recursively as client format
                    if (offset + len > bsonData.length) {
                        break;
                    }
                    byte[] inner = java.util.Arrays.copyOfRange(bsonData, offset, offset + len);
                    value = parseClientToMap(inner);
                    offset += len;
                    break;
                }
                default:
                    // Unknown type: stop to avoid corruption
                    return result;
            }
            result.put(key, value);
        }
        return result;
    }

    /**
     * Convert Map to BSON bytes (for update operators)
     */
    public static byte[] mapToBson(Map<String, Object> map) throws Exception {
        java.io.ByteArrayOutputStream baos = new java.io.ByteArrayOutputStream();

        // Reserve space for total size
        baos.write(new byte[4]);

        // Write _id first if present
        if (map.containsKey("_id")) {
            Object idValue = map.get("_id");
            baos.write(TYPE_STRING);
            baos.write("_id".getBytes("UTF-8"));
            baos.write(0);

            String idStr = String.valueOf(idValue);
            byte[] idBytes = idStr.getBytes("UTF-8");
            baos.write(intToBytes(idBytes.length + 1));
            baos.write(idBytes);
            baos.write(0);
        }

        for (Map.Entry<String, Object> entry : map.entrySet()) {
            String key = entry.getKey();
            Object value = entry.getValue();

            if (key.equals("_id")) {
                continue; // Already written
            }
            if (value == null) {
                baos.write(TYPE_NULL);
                baos.write(key.getBytes("UTF-8"));
                baos.write(0);

            } else if (value instanceof String) {
                baos.write(TYPE_STRING);
                baos.write(key.getBytes("UTF-8"));
                baos.write(0);

                String str = (String) value;
                byte[] strBytes = str.getBytes("UTF-8");
                baos.write(intToBytes(strBytes.length + 1));
                baos.write(strBytes);
                baos.write(0);

            } else if (value instanceof Integer) {
                baos.write(TYPE_INT32);
                baos.write(key.getBytes("UTF-8"));
                baos.write(0);
                baos.write(intToBytes((Integer) value));

            } else if (value instanceof Long) {
                baos.write(TYPE_INT64);
                baos.write(key.getBytes("UTF-8"));
                baos.write(0);
                baos.write(longToBytes((Long) value));

            } else if (value instanceof Double) {
                baos.write(TYPE_DOUBLE);
                baos.write(key.getBytes("UTF-8"));
                baos.write(0);
                baos.write(doubleToBytes((Double) value));

            } else if (value instanceof Boolean) {
                baos.write(TYPE_BOOL);
                baos.write(key.getBytes("UTF-8"));
                baos.write(0);
                baos.write((Boolean) value ? 1 : 0);
            }
        }

        baos.write(0); // End marker

        byte[] result = baos.toByteArray();

        // Write total size at beginning
        byte[] sizeBytes = intToBytes(result.length);
        System.arraycopy(sizeBytes, 0, result, 0, 4);

        return result;
    }
}
