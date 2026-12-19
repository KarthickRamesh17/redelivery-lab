package io.github.karthickramesh17.redelivery.inventory;

import io.github.karthickramesh17.redelivery.HtmlReport;
import io.github.karthickramesh17.redelivery.Report;
import io.github.karthickramesh17.redelivery.inventory.StockLedger.Stock;
import io.github.karthickramesh17.redelivery.kafka.KafkaReplay;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabase;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabaseBuilder;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabaseType;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static io.github.karthickramesh17.redelivery.inventory.InventoryApplication.TOPIC;
import static org.junit.jupiter.api.Assertions.*;

class InventoryReplayTest {
    private EmbeddedDatabase db;
    private StockLedger ledger;
    private InventoryListener listener;
    private DataSourceTransactionManager transactions;

    @BeforeEach
    void setup() {
        db = new EmbeddedDatabaseBuilder().generateUniqueName(true).setType(EmbeddedDatabaseType.H2)
                .addScript("schema.sql").build();
        ledger = new StockLedger(new JdbcTemplate(db));
        listener = new InventoryListener(JsonMapper.builder().build(), ledger);
        transactions = new DataSourceTransactionManager(db);
    }

    @AfterEach
    void teardown() {
        if (db != null) db.shutdown();
    }

    private record Balance(Stock bolts, Stock nuts) {
        @Override public String toString() {
            return "Bolts %d (%d moves) · Nuts %d (%d moves)".formatted(
                    bolts.quantity(), bolts.movements(), nuts.quantity(), nuts.movements());
        }
    }

    private static ConsumerRecord<String, String> event(String sku, long offset, String id, int delta) {
        String json = "{\"id\":\"%s\",\"delta\":%d}".formatted(id, delta);
        return new ConsumerRecord<>(TOPIC, sku.equals("BOLT") ? 0 : 1, offset, sku, json);
    }

    private static Stock count(List<Movement> rows, String sku) {
        var matches = rows.stream().filter(m -> m.sku().equals(sku)).toList();
        return new Stock(matches.stream().mapToLong(Movement::delta).sum(), matches.size());
    }

    @Test
    void compareNaiveCountingWithTheRealListenerAcrossTwoProducts() throws IOException {
        var plan = KafkaReplay.of(List.of(
                event("BOLT", 40, "shipment-1", 12),
                event("NUT", 40, "shipment-1", 6),
                event("BOLT", 41, "sale-2", -3),
                event("NUT", 41, "return-3", 2)))
                .withBatchRetries().withReordering();

        var expected = new Balance(new Stock(9, 2), new Stock(8, 2));
        var naive = plan.check(ArrayList<Movement>::new,
                (rows, record) -> rows.add(listener.parse(record)),
                rows -> new Balance(count(rows, "BOLT"), count(rows, "NUT")), expected);
        var guarded = plan.checkInTransaction(transactions, listener::receive,
                () -> new Balance(ledger.stock("BOLT"), ledger.stock("NUT")), expected);

        assertEquals(18, guarded.results().size());
        assertEquals(13, naive.failures());
        guarded.assertPassed();
        assertEquals(new Stock(0, 0), ledger.stock("BOLT"));
        assertEquals(new Stock(0, 0), ledger.stock("NUT"));

        var reports = new LinkedHashMap<String, Report<Balance>>();
        reports.put("Count every delivery", naive);
        reports.put("Unique SKU + movement ID", guarded);
        var html = HtmlReport.render("Inventory adjustments",
                List.of("BOLT +12", "NUT +6", "BOLT -3", "NUT +2"), reports);
        Files.writeString(Files.createDirectories(Path.of("target")).resolve("inventory-replay.html"), html);
    }

    @Test
    void aConflictingMovementRollsBackEarlierWritesInEverySchedule() {
        var report = KafkaReplay.of(List.of(event("BOLT", 40, "shipment-1", 12),
                event("BOLT", 41, "shipment-1", 99))).withReordering()
                .checkInTransaction(transactions, listener::receive, () -> ledger.stock("BOLT"), new Stock(12, 1));
        assertEquals(6, report.failures());
        report.results().forEach(r -> assertInstanceOf(InvalidMovement.class, r.error()));
        assertEquals(2, report.results().getFirst().failedStep());
        assertEquals(new Stock(0, 0), ledger.stock("BOLT"));
    }

    @Test
    void rollbackPreservesBaselineRowsEvenWhenObservationThrows() {
        ledger.apply(new Movement("BOLT", "seed", 5));
        var plan = KafkaReplay.of(List.of(event("BOLT", 11, "adjust", -1)));
        assertThrows(IllegalStateException.class, () -> plan.checkInTransaction(transactions,
                listener::receive, () -> { throw new IllegalStateException("probe failed"); }, new Stock(4, 2)));
        assertEquals(new Stock(5, 1), ledger.stock("BOLT"));
    }

    @Test
    void concurrentCopiesOfOneMovementInsertASingleRow() throws Exception {
        var start = new CyclicBarrier(2);
        var movement = new Movement("BOLT", "delivery-1", 12);
        Callable<Boolean> apply = () -> {
            start.await(5, TimeUnit.SECONDS);
            return ledger.apply(movement);
        };
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var a = pool.submit(apply);
            var b = pool.submit(apply);
            assertNotEquals(a.get(10, TimeUnit.SECONDS), b.get(10, TimeUnit.SECONDS));
        }
        assertEquals(new Stock(12, 1), ledger.stock("BOLT"));
    }

    @Test
    void freshDatabaseConnectionAfterRestartStillRecognizesAMovement(@TempDir Path directory) {
        String url = "jdbc:h2:file:" + directory.resolve("inventory").toAbsolutePath();
        var first = new DriverManagerDataSource(url, "sa", "");
        new ResourceDatabasePopulator(new ClassPathResource("schema.sql")).execute(first);
        var movement = new Movement("BOLT", "shipment-1", 12);
        assertTrue(new StockLedger(new JdbcTemplate(first)).apply(movement));

        // DriverManagerDataSource closes the physical connection after each operation.
        var reopened = new StockLedger(new JdbcTemplate(new DriverManagerDataSource(url, "sa", "")));
        assertFalse(reopened.apply(movement));
        assertEquals(new Stock(12, 1), reopened.stock("BOLT"));
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"", "garbage", "null", "[]", "{}", "{\"id\":\"\",\"delta\":1}",
            "{\"id\":\"x\",\"delta\":0}", "{\"id\":\"x\",\"delta\":1.2}",
            "{\"id\":\"x\",\"delta\":2147483648}", "{\"id\":\"x\",\"delta\":\"2\"}",
            "{\"id\":\"x\",\"id\":\"y\",\"delta\":1}", "{\"id\":\"x\",\"delta\":1} {}"})
    void rejectsInvalidPayloadWithoutWriting(String value) {
        assertThrows(InvalidMovement.class, () -> listener.receive(new ConsumerRecord<>(TOPIC, 0, 1, "BOLT", value)));
        assertEquals(new Stock(0, 0), ledger.stock("BOLT"));
    }

    @Test
    void aMissingProductKeyCannotMoveStock() {
        assertThrows(InvalidMovement.class, () -> listener.receive(new ConsumerRecord<>(
                TOPIC, 0, 1, null, "{\"id\":\"shipment-1\",\"delta\":1}")));
    }
}
