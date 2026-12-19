package io.github.karthickramesh17.redelivery;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.IntStream;

/** Dependency-free regression checks. Assertion failures exit with nonzero status. */
public final class Checks {
    private Checks() {}
    private static int count;

    public static void main(String[] args) throws Exception {
        test("one event has one distinct retry", () ->
                equal(List.of(List.of(1), List.of(1, 1)), orders(1, true)));
        test("two events have one distinct swap", () ->
                equal(List.of(List.of(1, 2), List.of(1, 1, 2), List.of(1, 2, 1),
                        List.of(1, 2, 2), List.of(1, 2, 1, 2), List.of(2, 1)), orders(2, true)));
        test("every size preserves first deliveries and covers all duplicate positions", Checks::coverage);
        test("partial checkpoints retry just the remaining batch", () -> {
            var plan = Replay.of(List.of(1, 2, 3, 4));
            var retries = plan.withBatchRetries();
            var orders = observe(retries).results().stream().map(Report.Result::order).toList();
            equal(14, orders.size());
            equal(List.of(1, 2, 3, 4, 2, 3, 4), orders.get(12));
            equal(List.of(1, 2, 3, 4, 3, 4), orders.get(13));
            equal(12, observe(plan).results().size());
            equal(18, observe(retries.withReordering()).results().size());
            equal(observe(retries.withReordering()), observe(plan.withReordering().withBatchRetries()));
            for (int size = 1; size <= Replay.MAX_EVENTS; size++) {
                var input = IntStream.rangeClosed(1, size).boxed().toList();
                var all = observe(Replay.of(input).withBatchRetries().withReordering()).results();
                equal(all.size(), new HashSet<>(all.stream().map(Report.Result::order).toList()).size());
            }
        });
        test("cleanup follows the snapshot and also runs when delivery fails", () -> {
            var cleaned = new ArrayList<Integer>();
            var report = Replay.of(List.of(1)).check(ArrayList<Integer>::new, (fixture, event) -> {
                fixture.add(event);
                if (fixture.size() > 1) throw new IllegalStateException("repeat");
            }, List::copyOf, List.of(1), fixture -> {
                cleaned.add(fixture.size());
                fixture.clear();
            });
            equal(List.of(1), report.results().getFirst().actual());
            equal(1L, report.failures());
            equal(List.of(1, 2), cleaned);
        });
        test("observation errors clean up and cleanup errors stop replay", () -> {
            var cleanup = new ArrayList<Object>();
            var plan = Replay.of(List.of(1));
            expect(AssertionError.class, () -> plan.check(Object::new, (f, e) -> {},
                    f -> { throw new AssertionError(); }, 1, cleanup::add));
            equal(1, cleanup.size());
            expect(IllegalStateException.class, () -> plan.check(Object::new, (f, e) -> {}, f -> 1, 1,
                    f -> { throw new IllegalStateException("rollback failed"); }));
        });
        test("ordering is opt-in and does not mutate the plan", () -> {
            var plan = Replay.of(List.of(1, 2, 3));
            equal(11, observe(plan.withReordering()).results().size());
            equal(8, observe(plan).results().size());
            equal(observe(plan), observe(plan));
        });
        test("equal values still have different positions", () -> {
            var trace = observe(Replay.of(List.of(1, 1)));
            equal(5, trace.results().size());
            equal(List.of(1, 1), trace.results().getFirst().actual());
        });
        test("immutable trace and result lists", () -> {
            var original = new ArrayList<>(List.of(1, 2));
            var plan = Replay.of(original);
            original.clear();
            var report = observe(plan);
            equal(List.of(1, 2), report.results().getFirst().actual());
            expect(UnsupportedOperationException.class, () -> report.results().clear());
            expect(UnsupportedOperationException.class, () -> report.results().getFirst().order().clear());
        });
        test("bad inputs fail early", () -> {
            expect(IllegalArgumentException.class, () -> Replay.of(List.of()));
            expect(IllegalArgumentException.class, () -> Replay.of(java.util.Collections.nCopies(33, 1)));
            expect(NullPointerException.class, () -> Replay.of(java.util.Arrays.asList(1, null)));
            expect(NullPointerException.class, () ->
                    Replay.of(List.of(1)).check(Object::new, (f, e) -> {}, f -> null, "ok"));
        });
        test("a fresh fixture is used for every schedule", () -> {
            var instances = new HashSet<Object>();
            var result = Replay.of(List.of(1, 2, 3)).check(Object::new,
                    (fixture, event) -> instances.add(fixture), instances::contains, true);
            result.assertPassed();
            equal(8, instances.size());
        });
        test("the baseline must match the declared oracle", () -> {
            var report = Replay.of(List.of(42)).check(Object::new, (f, e) -> {}, f -> 0, 1);
            equal(2L, report.failures());
            var error = expect(AssertionError.class, report::assertPassed);
            contains(error.getMessage(), "Original order [1]");
        });
        test("a thrown delivery preserves step, cause and later scenarios", () -> {
            var problem = new IllegalStateException("duplicate");
            var report = Replay.of(List.of(1, 2)).check(HashSet<Integer>::new, (seen, event) -> {
                if (!seen.add(event)) throw problem;
            }, HashSet::size, 2);
            equal(4L, report.failures());
            equal(2, report.results().get(1).failedStep());
            equal(3, report.results().get(2).failedStep());
            equal(3, report.results().getLast().failedStep());
            var error = expect(AssertionError.class, report::assertPassed);
            equal(problem, error.getCause());
            contains(error.getMessage(), "[1, 1, 2]");
        });
        test("fixture bugs and assertion errors propagate", () -> {
            var plan = Replay.of(List.of(1));
            expect(IllegalArgumentException.class, () ->
                    plan.check(() -> { throw new IllegalArgumentException(); }, (f, e) -> {}, f -> 1, 1));
            expect(IllegalStateException.class, () ->
                    plan.check(Object::new, (f, e) -> {}, f -> { throw new IllegalStateException(); }, 1));
            expect(AssertionError.class, () ->
                    plan.check(Object::new, (f, e) -> { throw new AssertionError(); }, f -> 1, 1));
        });
        test("demo distinguishes duplicates and reordered first deliveries", () -> {
            var reports = OrderDemo.compare();
            equal(6L, reports.get("Naive").failures());
            equal(2L, reports.get("ID filter").failures());
            reports.get("ID + version").assertPassed();
            contains(reports.get("Naive").results().get(6).observation(), "2 emails");
            contains(reports.get("ID filter").results().get(9).observation(), "PACKED");
        });
        test("HTML escapes labels, snapshot and exception text", () -> {
            String input = "<script>'&\"</script>";
            var report = Replay.of(List.of(1)).check(Object::new,
                    (f, e) -> { throw new IllegalStateException(input); }, f -> "ok", input);
            String html = HtmlReport.render(input, List.of(input), Map.of(input, report));
            if (html.contains("<script>")) throw new AssertionError("Unescaped content");
            contains(html, "&lt;script&gt;&#39;&amp;&quot;&lt;/script&gt;");
            contains(html, "Step 1 threw");
        });
        test("comparison rejects unrelated plans and missing labels", () -> {
            var a = observe(Replay.of(List.of(1, 2)));
            var b = observe(Replay.of(List.of(1, 2)).withReordering());
            expect(IllegalArgumentException.class, () ->
                    HtmlReport.render("X", List.of("A"), Map.of("a", a)));
            expect(IllegalArgumentException.class, () ->
                    HtmlReport.render("X", List.of("A", "B"), Map.of("a", a, "b", b)));
        });
        test("command exit status reflects selected handler", () -> {
            var out = new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8);
            equal(0, OrderDemo.run(new String[]{}, out));
            equal(0, OrderDemo.run(new String[]{"--help"}, out));
            equal(1, OrderDemo.run(new String[]{"--check", "naive"}, out));
            equal(1, OrderDemo.run(new String[]{"--check", "dedup"}, out));
            equal(0, OrderDemo.run(new String[]{"--check", "guarded"}, out));
            equal(2, OrderDemo.run(new String[]{"--check", "typo"}, out));
            equal(2, OrderDemo.run(new String[]{"--html"}, out));
        });
        test("HTML export includes all demo schedules", () -> {
            var path = Files.createTempFile("replay-test", ".html");
            try (var out = new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8)) {
                equal(0, OrderDemo.run(new String[]{"--html", path.toString()}, out));
                var html = Files.readString(path);
                equal(11, html.split("<details ").length - 1);
                contains(html, "SHIPPED / 2 emails");
            } finally {
                Files.delete(path);
            }
        });
        System.out.println(count + " checks passed.");
    }

    private static void coverage() {
        for (int n = 1; n <= Replay.MAX_EVENTS; n++) {
            var base = IntStream.rangeClosed(1, n).boxed().toList();
            var batch = orders(n, false);
            equal(1 + n * (n + 1) / 2 + (n > 1 ? 1 : 0), batch.size());
            for (var order : batch) equal(base, order.stream().distinct().toList());
            var all = orders(n, true);
            equal(batch.size() + n - 1 + (n > 2 ? 1 : 0), all.size());
            equal(all.size(), new HashSet<>(all).size());
            for (var order : all) {
                if (order.size() == n) equal(base, order.stream().sorted().toList());
            }
            var positions = new LinkedHashMap<Integer, Integer>();
            for (var order : batch) {
                if (order.size() != n + 1) continue;
                for (int i = 0; i < order.size(); i++) {
                    int id = order.get(i);
                    if (order.indexOf(id) < i) positions.merge(id, 1, Integer::sum);
                }
            }
            for (int id = 1; id <= n; id++) equal(n - id + 1, positions.get(id));
        }
    }

    private static Report<List<Integer>> observe(Replay<Integer> plan) {
        return plan.check(ArrayList<Integer>::new, ArrayList::add, List::copyOf, List.of());
    }

    private static List<List<Integer>> orders(int length, boolean reorder) {
        var plan = Replay.of(IntStream.rangeClosed(1, length).boxed().toList());
        var report = observe(reorder ? plan.withReordering() : plan);
        for (var result : report.results()) equal(result.order(), result.actual());
        return report.results().stream().map(Report.Result::order).toList();
    }

    @FunctionalInterface private interface Check { void run() throws Exception; }

    private static void test(String name, Check check) throws Exception {
        check.run();
        count++;
        System.out.println("PASS " + name);
    }
    private static void equal(Object want, Object got) {
        if (!Objects.equals(want, got)) throw new AssertionError("Expected " + want + ", got " + got);
    }
    private static void contains(String text, String part) {
        if (!text.contains(part)) throw new AssertionError("Missing " + part);
    }
    private static <T extends Throwable> T expect(Class<T> type, Runnable action) {
        try {
            action.run();
        } catch (Throwable error) {
            if (type.isInstance(error)) return type.cast(error);
            throw new AssertionError("Unexpected exception", error);
        }
        throw new AssertionError("Expected " + type.getName());
    }
}
