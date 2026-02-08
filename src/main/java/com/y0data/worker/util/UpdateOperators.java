package com.y0data.worker.util;

import java.util.*;

/**
 * Update operators engine - MongoDB-style partial updates Supports: $set,
 * $unset, $inc, $push, $pull
 */
public class UpdateOperators {

    /**
     * Apply update operators to existing BSON document
     *
     * @param existingBsonData Original BSON document
     * @param updateSpec Update specification with operators (e.g., { $set: {
     * age: 30 } })
     * @return Modified BSON document
     */
    public static byte[] applyUpdateOperators(byte[] existingBsonData, Map<String, Object> updateSpec) throws Exception {
        // Parse existing BSON to Map
        Map<String, Object> document = BSONUtils.bsonToMap(existingBsonData);

        // Apply each operator
        for (Map.Entry<String, Object> entry : updateSpec.entrySet()) {
            String operator = entry.getKey();
            Object operand = entry.getValue();

            switch (operator) {
                case "$set":
                    applySet(document, (Map<String, Object>) operand);
                    break;

                case "$unset":
                    applyUnset(document, (Map<String, Object>) operand);
                    break;

                case "$inc":
                    applyInc(document, (Map<String, Object>) operand);
                    break;

                case "$push":
                    applyPush(document, (Map<String, Object>) operand);
                    break;

                case "$pull":
                    applyPull(document, (Map<String, Object>) operand);
                    break;

                default:
                    // Not an operator - treat as full document replacement
                    return BSONUtils.mapToBson(updateSpec);
            }
        }

        // Convert modified document back to BSON
        return BSONUtils.mapToBson(document);
    }

    /**
     * $set: { field: value } - Set field value
     */
    private static void applySet(Map<String, Object> document, Map<String, Object> fields) {
        for (Map.Entry<String, Object> entry : fields.entrySet()) {
            String fieldPath = entry.getKey();
            Object value = entry.getValue();

            // Handle nested paths (e.g., "address.city")
            if (fieldPath.contains(".")) {
                setNestedField(document, fieldPath, value);
            } else {
                document.put(fieldPath, value);
            }
        }
    }

    /**
     * $unset: { field: "" } - Remove field
     */
    private static void applyUnset(Map<String, Object> document, Map<String, Object> fields) {
        for (String fieldPath : fields.keySet()) {
            if (fieldPath.contains(".")) {
                unsetNestedField(document, fieldPath);
            } else {
                document.remove(fieldPath);
            }
        }
    }

    /**
     * $inc: { field: amount } - Increment numeric field
     */
    private static void applyInc(Map<String, Object> document, Map<String, Object> fields) {
        for (Map.Entry<String, Object> entry : fields.entrySet()) {
            String fieldPath = entry.getKey();
            Object increment = entry.getValue();

            Object currentValue = getNestedField(document, fieldPath);

            // Convert to number
            double current = 0;
            if (currentValue instanceof Number) {
                current = ((Number) currentValue).doubleValue();
            }

            double incAmount = 0;
            if (increment instanceof Number) {
                incAmount = ((Number) increment).doubleValue();
            }

            double result = current + incAmount;

            // Keep integer if both are integers
            if (increment instanceof Integer && currentValue instanceof Integer) {
                setNestedField(document, fieldPath, (int) result);
            } else if (increment instanceof Long || currentValue instanceof Long) {
                setNestedField(document, fieldPath, (long) result);
            } else {
                setNestedField(document, fieldPath, result);
            }
        }
    }

    /**
     * $push: { array: value } - Add element to array
     */
    private static void applyPush(Map<String, Object> document, Map<String, Object> fields) {
        for (Map.Entry<String, Object> entry : fields.entrySet()) {
            String fieldPath = entry.getKey();
            Object value = entry.getValue();

            Object currentValue = getNestedField(document, fieldPath);

            List<Object> array;
            if (currentValue instanceof List) {
                array = (List<Object>) currentValue;
            } else {
                array = new ArrayList<>();
            }

            array.add(value);
            setNestedField(document, fieldPath, array);
        }
    }

    /**
     * $pull: { array: value } - Remove matching elements from array
     */
    private static void applyPull(Map<String, Object> document, Map<String, Object> fields) {
        for (Map.Entry<String, Object> entry : fields.entrySet()) {
            String fieldPath = entry.getKey();
            Object value = entry.getValue();

            Object currentValue = getNestedField(document, fieldPath);

            if (currentValue instanceof List) {
                List<Object> array = (List<Object>) currentValue;
                array.removeIf(item -> Objects.equals(item, value));
                setNestedField(document, fieldPath, array);
            }
        }
    }

    /**
     * Get nested field value (e.g., "address.city")
     */
    private static Object getNestedField(Map<String, Object> document, String path) {
        String[] parts = path.split("\\.");
        Object current = document;

        for (String part : parts) {
            if (current instanceof Map) {
                current = ((Map<String, Object>) current).get(part);
            } else {
                return null;
            }
        }

        return current;
    }

    /**
     * Set nested field value (e.g., "address.city" = "NYC")
     */
    private static void setNestedField(Map<String, Object> document, String path, Object value) {
        String[] parts = path.split("\\.");
        Map<String, Object> current = document;

        for (int i = 0; i < parts.length - 1; i++) {
            String part = parts[i];
            Object next = current.get(part);

            if (!(next instanceof Map)) {
                next = new HashMap<String, Object>();
                current.put(part, next);
            }

            current = (Map<String, Object>) next;
        }

        current.put(parts[parts.length - 1], value);
    }

    /**
     * Unset nested field (e.g., "address.city")
     */
    private static void unsetNestedField(Map<String, Object> document, String path) {
        String[] parts = path.split("\\.");
        Map<String, Object> current = document;

        for (int i = 0; i < parts.length - 1; i++) {
            String part = parts[i];
            Object next = current.get(part);

            if (!(next instanceof Map)) {
                return; // Path doesn't exist
            }

            current = (Map<String, Object>) next;
        }

        current.remove(parts[parts.length - 1]);
    }

    /**
     * Check if update spec contains operators
     */
    public static boolean hasOperators(Map<String, Object> updateSpec) {
        if (updateSpec == null || updateSpec.isEmpty()) {
            return false;
        }

        for (String key : updateSpec.keySet()) {
            if (key.startsWith("$")) {
                return true;
            }
        }

        return false;
    }
}
