package io.github.karthickramesh17.redelivery.inventory;

import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/** H2 append-only ledger. A single SQL insert is both the deduplication claim and the effect. */
@Component
class StockLedger {
    private final JdbcTemplate jdbc;

    StockLedger(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    boolean apply(Movement movement) {
        try {
            jdbc.update("INSERT INTO movement (sku, movement_id, delta) VALUES (?, ?, ?)",
                    movement.sku(), movement.id(), movement.delta());
            return true;
        } catch (DuplicateKeyException duplicate) {
            // H2 allows this lookup after a constraint violation. Never update the original row.
            Integer original = jdbc.queryForObject(
                    "SELECT delta FROM movement WHERE sku = ? AND movement_id = ?",
                    Integer.class, movement.sku(), movement.id());
            if (original == null || original != movement.delta()) {
                throw new InvalidMovement("Movement ID was reused with a different delta");
            }
            return false;
        }
    }

    record Stock(long quantity, long movements) {}

    Stock stock(String sku) {
        return jdbc.queryForObject("SELECT COALESCE(SUM(delta), 0), COUNT(*) FROM movement WHERE sku = ?",
                (rs, row) -> new Stock(rs.getLong(1), rs.getLong(2)), sku);
    }
}
