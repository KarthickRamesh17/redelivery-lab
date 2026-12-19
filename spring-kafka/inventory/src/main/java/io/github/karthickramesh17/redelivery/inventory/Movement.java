package io.github.karthickramesh17.redelivery.inventory;

import java.util.regex.Pattern;

/** One additive adjustment. Movement IDs are scoped to a single product. */
record Movement(String sku, String id, int delta) {
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z0-9._-]{1,64}");

    Movement {
        if (sku == null || !IDENTIFIER.matcher(sku).matches()) {
            throw new InvalidMovement("The Kafka key must be a valid SKU");
        }
        if (id == null || !IDENTIFIER.matcher(id).matches()) {
            throw new InvalidMovement("A valid movement ID is required");
        }
        if (delta == 0) throw new InvalidMovement("A zero movement has no effect");
    }
}
