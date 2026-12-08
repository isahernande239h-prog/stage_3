package es.ulpgc.bigdata.searchengine.web;

import java.util.LinkedHashMap;
import java.util.Map;

/** Error with its HTTP status. All the APIs return it the same way: {"error": {"code", "message", ...}}. */
public class ApiError extends RuntimeException {
    private final int status;
    private final String code;
    private final String parameter;

    public ApiError(int status, String code, String message) {
        this(status, code, message, null);
    }

    public ApiError(int status, String code, String message, String parameter) {
        super(message);
        this.status = status;
        this.code = code;
        this.parameter = parameter;
    }

    public static ApiError invalidParameter(String parameter, String message) {
        return new ApiError(400, "invalid_parameter", message, parameter);
    }

    public int status() {
        return status;
    }

    public Map<String, Object> body() {
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("code", code);
        error.put("message", getMessage());
        if (parameter != null) error.put("parameter", parameter);
        return Map.of("error", error);
    }
}
