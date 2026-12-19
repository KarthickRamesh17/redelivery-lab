package io.github.karthickramesh17.redelivery;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Produces a self-contained, script-free HTML comparison for reports on the same plan. */
public final class HtmlReport {
    private HtmlReport() {}

    /**
     * Renders final observations, including the text of any handler exceptions.
     * Only use synthetic or sanitized data in reports that you share.
     * @param title short name of the test
     * @param labels display names for events, in their original order
     * @param reports handler names mapped to reports from the same plan, in display order
     * @param <S> common snapshot type
     * @return HTML suitable for saving as a UTF-8 file
     */
    public static <S> String render(String title, List<String> labels, Map<String, Report<S>> reports) {
        if (reports.isEmpty()) throw new IllegalArgumentException("Supply at least one report");
        var first = reports.values().iterator().next();
        int size = first.results().size();
        if (labels.size() != first.results().getFirst().order().size()) {
            throw new IllegalArgumentException("Supply one label per original event");
        }
        for (var report : reports.values()) {
            if (!first.expected().equals(report.expected()) || report.results().size() != size) {
                throw new IllegalArgumentException("Use the same expected state and plan");
            }
            for (int i = 0; i < size; i++) {
                var a = first.results().get(i);
                var b = report.results().get(i);
                if (!a.name().equals(b.name()) || !a.order().equals(b.order())) {
                    throw new IllegalArgumentException("Use the same schedules");
                }
            }
        }

        var html = new StringBuilder("<!doctype html><html lang=\"en\"><meta charset=\"utf-8\">")
                .append("<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">")
                .append("<title>").append(escape(title)).append(" | Redelivery Lab</title>")
                .append(STYLE).append("<body><main><header><div class=\"brand\"><i></i>Redelivery Lab</div>")
                .append("<h1>").append(escape(title)).append("</h1><div class=\"trace\">");
        for (int i = 0; i < labels.size(); i++) {
            html.append("<span><b>").append(i + 1).append("</b>").append(escape(labels.get(i))).append("</span>");
        }
        html.append("</div><p>Expected outcome <strong>").append(escape(first.expected()))
                .append("</strong></p></header><section class=\"cards\" aria-label=\"Handler scores\">");
        reports.forEach((name, report) -> {
            long passed = size - report.failures();
            html.append("<article class=\"").append(passed == size ? "ok" : "bad").append("\"><h2>")
                    .append(escape(name)).append("</h2><div><strong>").append(passed)
                    .append("</strong> / ").append(size).append(" passed</div><progress value=\"")
                    .append(passed).append("\" max=\"").append(size)
                    .append("\" aria-label=\"Scenarios passed\"></progress></article>");
        });
        html.append("</section><section class=\"runs\"><h2>Delivery sequences</h2>")
                .append("<input type=\"checkbox\" id=\"filter\"><label for=\"filter\">Only show failures</label>")
                .append("<p>Open a sequence to compare results. Each number refers to an original event.</p>");
        boolean expanded = false;
        for (int i = 0; i < size; i++) {
            int index = i;
            var sample = first.results().get(i);
            long failed = reports.values().stream().filter(r -> !r.passed(r.results().get(index))).count();
            html.append("<details class=\"").append(failed == 0 ? "ok" : "bad").append("\"");
            if (!expanded && failed > 0) {
                html.append(" open");
                expanded = true;
            }
            html.append("><summary><span>").append(escape(sample.name()))
                    .append("</span><span class=\"seq\">");
            for (int n : sample.order()) {
                html.append("<b>").append(n).append("</b>");
            }
            html.append("</span><strong>").append(failed == 0 ? "All passed" : failed + " failed")
                    .append("</strong></summary><dl>");
            reports.forEach((name, report) -> {
                var result = report.results().get(index);
                boolean ok = report.passed(result);
                html.append("<div><dt>").append(escape(name)).append("</dt><dd class=\"")
                        .append(ok ? "ok" : "bad").append("\"><strong>").append(ok ? "Pass" : "Fail")
                        .append("</strong> ").append(escape(result.observation())).append("</dd></div>");
            });
            html.append("</dl></details>");
        }
        return html.append("<p class=\"empty\">All sequences passed.</p></section>")
                .append("<footer>Redelivery Lab &middot; Deterministic replay for Java</footer></main></body></html>")
                .toString();
    }

    private static String escape(Object value) {
        return Objects.requireNonNull(value).toString().replace("&", "&amp;")
                .replace("<", "&lt;").replace(">", "&gt;")
                .replace("\"", "&quot;").replace("'", "&#39;");
    }

    private static final String STYLE = """
        <style>
        *{box-sizing:border-box}
        body{margin:0;color:#162e37;background:#f3f5f4;font:16px/1.5 system-ui,sans-serif;overflow-wrap:anywhere}
        main{width:min(900px,94%);margin:2.5rem auto}
        header{padding:2rem;background:#102e39;color:#fff;border-radius:18px}
        .brand,.trace,.trace span,.seq{display:flex;align-items:center;gap:.7rem;flex-wrap:wrap}
        .brand{color:#9eedce;letter-spacing:.09em;font-size:.8rem;text-transform:uppercase;font-weight:750}
        i{width:18px;height:14px;border:3px solid currentColor;border-radius:4px;box-shadow:4px 4px #102e39,6px 6px currentColor}
        h1{font-size:clamp(2rem,6vw,3.2rem);line-height:1.1;letter-spacing:-.04em;margin:1.7rem 0 1.3rem}
        h2{font-size:1.05rem;line-height:1.3;margin:0 0 .6rem}
        header p{margin:1.5rem 0 0;color:#c5d8de}header strong{color:white;margin-left:.5rem}
        .trace span,.seq,dd,header strong{font:600 .88rem/1.6 ui-monospace,monospace}
        .trace span{gap:.4rem;margin-right:.5rem}.trace b{background:#9eedce;color:#102e39}
        b{background:#e9eff1;display:inline-grid;place-items:center;min-width:1.65rem;height:1.65rem;border-radius:6px}
        .cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,190px),1fr));gap:1rem;margin:1rem 0 2rem}
        article,details{background:#fff;border:1px solid #d6e1e3;border-radius:12px}
        article{padding:1.2rem;color:#596d74}article h2{color:#162e37}
        .ok{--ink:#006e55}.bad{--ink:#ac4226}
        article strong{font-size:2rem;color:var(--ink)}
        progress{display:block;width:100%;height:7px;border:none;accent-color:var(--ink);margin:.6rem 0}
        progress::-webkit-progress-bar{background:#e9eff1}progress::-webkit-progress-value{background:var(--ink)}
        .runs h2{font-size:1.45rem;display:inline-block;margin-right:1.5rem}
        #filter{width:1rem;height:1rem;vertical-align:middle;margin:0 .45rem 0 0;accent-color:#006e55}
        label{font-size:.92rem;cursor:pointer;white-space:nowrap}
        .runs p,footer{font-size:.92rem;color:#506871;margin:.25rem 0 1.3rem}
        details{margin:.55rem 0;overflow:hidden}
        summary{cursor:pointer;display:grid;grid-template-columns:1.2rem 1fr 1fr auto;gap:.75rem;align-items:center;
                padding:1rem;list-style:none;font-weight:600}
        summary::-webkit-details-marker{display:none}summary:focus-visible{outline-offset:-4px}
        summary:before{content:"+";font-size:1.25rem;color:#56717c}details[open] summary:before{content:"−"}
        summary:hover,details[open] summary{background:#f8fafb}
        .seq{gap:.35rem}summary strong,dd strong{color:var(--ink);font:700 .85rem system-ui,sans-serif}
        summary strong{min-width:5rem;text-align:right}
        dl{margin:0;padding:.4rem 1.2rem .6rem}dl div{display:flex;gap:.4rem;justify-content:space-between;flex-wrap:wrap;
            border-top:1px solid #edf0f0;padding:.6rem 0}dd{margin:0}dd strong{margin-right:.5rem}
        footer{text-align:center;margin:2rem 0}
        #filter:checked~details.ok,.empty{display:none}
        #filter:checked~.empty{display:block}#filter:checked~details.bad~.empty{display:none}
        @media(max-width:650px){
            main{margin:1rem auto}header{padding:1.25rem}header strong{display:block;margin:.25rem 0}
            .cards{grid-template-columns:1fr;gap:.45rem;margin-bottom:1.4rem}
            article{display:grid;grid-template-columns:1fr auto;align-items:center;padding:.6rem 1rem}
            article h2{margin:0}article strong{font-size:1.25rem}progress{grid-column:1/-1;margin:.35rem 0}
            .runs h2{display:block}summary{grid-template-columns:.8rem 1fr auto;gap:.45rem;padding:.75rem}
            .seq{grid-column:2/-1;grid-row:2}summary strong{min-width:0}dl{padding:.35rem .75rem}
            dl div{display:block}
        }
        @media print{main{width:100%;margin:0}header{print-color-adjust:exact}details{break-inside:avoid}label,input{display:none}}
        </style>
        """;
}
