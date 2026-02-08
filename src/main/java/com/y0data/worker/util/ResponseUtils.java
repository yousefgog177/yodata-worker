package com.y0data.worker.util;

import java.util.HashMap;
import java.util.Map;

/**
 * Response utilities for event handlers Provides common methods to create
 * success and error responses
 */
public class ResponseUtils {

    /**
     * Create a success response
     */
    public static Map<String, Object> createSuccessResponse(String message, Map<String, Object> data) {
        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("message", message);
        response.put("data", data);
        return response;
    }

    /**
     * Create an error response
     */
    public static Map<String, Object> createErrorResponse(String error) {
        Map<String, Object> response = new HashMap<>();
        response.put("success", false);
        response.put("error", error);
        return response;
    }
}
