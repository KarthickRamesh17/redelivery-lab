package io.github.karthickramesh17.redelivery;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Runnable example using synthetic order events and an in-memory email counter. */
public final class OrderDemo {
    private OrderDemo() {}

    private enum Stage { CREATED, PACKED, SHIPPED }
    private record Event(String id, int version, Stage stage) {}
    private static final List<Event> EVENTS = List.of(
            new Event("evt-a", 1, Stage.CREATED),
            new Event("evt-b", 2, Stage.PACKED),
            new Event("evt-c", 3, Stage.SHIPPED));

    record Snapshot(Stage stage, int emails) {
        @Override public String toString() {
            return stage + " / " + emails + (emails == 1 ? " email" : " emails");
        }
    }

    private enum Mode {
        NAIVE("Naive", "Applies every arrival"),
        DEDUP("ID filter", "Ignores previously seen IDs"),
        GUARDED("ID + version", "Also rejects older versions");

        final String title;
        final String detail;
        Mode(String title, String detail) {
            this.title = title;
            this.detail = detail;
        }
    }

    private static final class OrderView {
        private final Mode mode;
        private final Set<String> seen = new HashSet<>();
        private Stage stage;
        private int version;
        private int emails;

        OrderView(Mode mode) { this.mode = mode; }

        void handle(Event event) {
            if (mode != Mode.NAIVE && !seen.add(event.id())) return;
            if (mode == Mode.GUARDED && event.version() <= version) return;
            version = event.version();
            stage = event.stage();
            if (stage == Stage.SHIPPED) emails++;
        }

        Snapshot snapshot() { return new Snapshot(stage, emails); }
    }

    static Map<String, Report<Snapshot>> compare() {
        var plan = Replay.of(EVENTS).withReordering();
        var expected = new Snapshot(Stage.SHIPPED, 1);
        var results = new LinkedHashMap<String, Report<Snapshot>>();
        for (Mode mode : Mode.values()) {
            results.put(mode.title, plan.check(() -> new OrderView(mode),
                    OrderView::handle, OrderView::snapshot, expected));
        }
        return results;
    }

    /** Standalone demonstration. Run with --help for options.
     * @param args command line arguments
     */
    public static void main(String[] args) {
        try {
            int status = run(args, System.out);
            if (status != 0) System.exit(status);
        } catch (IOException | IllegalArgumentException ex) {
            System.err.println("Cannot write report. " + ex.getMessage());
            System.exit(2);
        }
    }

    static int run(String[] args, PrintStream out) throws IOException {
        String usage = "Usage: java -jar redelivery-lab.jar [--html FILE | --check naive|dedup|guarded]";
        if (args.length == 1 && args[0].equals("--help")) {
            out.println(usage);
            return 0;
        }
        boolean html = args.length == 2 && args[0].equals("--html") && !args[1].isBlank();
        Mode only = null;
        if (args.length == 2 && args[0].equals("--check")) {
            only = switch (args[1]) {
                case "naive" -> Mode.NAIVE;
                case "dedup" -> Mode.DEDUP;
                case "guarded" -> Mode.GUARDED;
                default -> null;
            };
        }
        if (args.length != 0 && !html && only == null) {
            out.println(usage);
            return 2;
        }
        var results = compare();
        out.println("Redelivery Lab | #1 Created, #2 Packed, #3 Shipped");
        out.println("Expected SHIPPED / 1 email");
        for (Mode mode : Mode.values()) {
            if (only != null && only != mode) continue;
            var report = results.get(mode.title);
            long passed = report.results().size() - report.failures();
            out.printf("%n%s    %d/%d passed    %s%n", mode.title, passed, report.results().size(), mode.detail);
            for (var result : report.results()) {
                if (!report.passed(result)) {
                    out.printf("  FAIL  %-25s %-20s %s%n", result.name(), result.order(), result.observation());
                }
            }
        }
        if (html) {
            var labels = EVENTS.stream().map(e -> e.stage().toString()).toList();
            String body = HtmlReport.render("Order delivery", labels, results);
            Files.writeString(Path.of(args[1]), body, StandardCharsets.UTF_8);
            out.println("\nWrote " + args[1]);
        }
        // Comparison mode demonstrates expected failures. Only the guarded handler must pass.
        return results.get(only == null ? Mode.GUARDED.title : only.title).failures() == 0 ? 0 : 1;
    }
}
