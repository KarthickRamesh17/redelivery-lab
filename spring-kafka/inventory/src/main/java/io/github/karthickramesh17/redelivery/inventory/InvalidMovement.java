package io.github.karthickramesh17.redelivery.inventory;

/** Permanent input failures. Repeating the same bytes will not make them valid. */
final class InvalidMovement extends RuntimeException {
    private static final long serialVersionUID = 1L;

    InvalidMovement(String reason) {
        super(reason);
    }
}
