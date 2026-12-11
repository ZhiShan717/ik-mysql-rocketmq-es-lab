package com.example.iksync;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;

public final class Models {
    private Models() { }

    public record Dish(String id, String name, String category, BigDecimal price,
                       int sales, String status, long version) { }
    public record DishInput(String name, String category, BigDecimal price,
                            Integer sales, String status) { }
    public record ChangeEvent(String eventId, String dishId, long version) { }
    public record WriteResult(Dish dish, String eventId) { }
    public record Pending(String eventId, String dishId, long version, int attempts) { }
    public record HttpResult(int httpStatus, JsonNode body) { }

    public static void checkId(String id) {
        if (id == null || !id.matches("[A-Za-z0-9_-]{1,64}")) {
            throw new IllegalArgumentException("id must contain 1..64 ASCII letters, digits, _ or -");
        }
    }

    public static void validate(DishInput input) {
        if (input == null || !text(input.name(), 200) || !text(input.category(), 80)
                || !text(input.status(), 20) || input.sales() == null || input.sales() < 0
                || input.price() == null || input.price().signum() < 0
                || input.price().scale() > 2
                || input.price().compareTo(new BigDecimal("99999999.99")) > 0) {
            throw new IllegalArgumentException("Invalid dish fields, nonnegative price (2 decimals) or sales");
        }
    }

    private static boolean text(String value, int max) {
        return value != null && !value.isBlank() && value.length() <= max;
    }

    public static String errorText(Throwable failure) {
        String text = failure.getClass().getSimpleName() + ": " + failure.getMessage();
        return text.substring(0, Math.min(text.length(), 1900));
    }
}
