import io.github.karthickramesh17.redelivery.Replay;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

// Run with java -cp build/redelivery-lab.jar examples/LoyaltyPoints.java
public class LoyaltyPoints {
    record Adjustment(String transaction, int delta) {}

    static class Wallet {
        final Set<String> processed = new HashSet<>();
        int points;

        void apply(Adjustment event) {
            // These deltas are additive. Dropping an unseen older delta would lose points.
            if (processed.add(event.transaction())) points += event.delta();
        }
    }

    public static void main(String[] args) {
        var trace = List.of(new Adjustment("earn-A", 100),
                            new Adjustment("earn-B", 50),
                            new Adjustment("spend-C", -30));
        var report = Replay.of(trace).withReordering()
                .check(Wallet::new, Wallet::apply, w -> w.points, 120);
        report.assertPassed();
        System.out.println(report.results().size() + " schedules passed. Final balance = 120 points.");
    }
}
