import { icon, parcel } from "./icons.js";

const $ = s => document.querySelector(s);
const $$ = s => [...document.querySelectorAll(s)];
const catalog = JSON.parse($("#catalog").textContent);
$$("[data-icon]").forEach(el => { el.innerHTML = icon(el.dataset.icon); });
const preset = $("#preset");
const getPlan = (key, seq) => catalog[key].cases.find(p => p.sequence === seq);
const link = (key, seq) => "?case=" + key + "&sequence=" + seq;
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));
let mode, plan, selected, running = false, copyTimer;
let filter = "all", rows, version = 0;

function choose(key, sequence) {
  mode = key;
  const model = catalog[key];
  plan = getPlan(key, sequence) || getPlan(key, model.defaultSequence);
  $$("[data-mode]").forEach(b => b.setAttribute("aria-pressed", b.dataset.mode === key));
  preset.replaceChildren(...model.cases.map(p => new Option(p.label, p.sequence)));
  preset.value = plan.sequence;
  $("#count").textContent = plan.steps.length + " events";
  const trace = $("#trace");
  trace.style.setProperty("--n", plan.steps.length);
  trace.className = plan.steps.length > 5 ? "long" : "";
  trace.innerHTML = plan.steps.map((s,i) => {
    const flag = s.duplicate ? "Duplicate" : s.stale ? "Late" : "";
    return `<button class="event ${flag ? "repeat" : ""}" aria-pressed="false"
        aria-label="Delivery ${i+1}, ${s.title}, ${s.id} ${flag}">
      <span class="crate">${flag ? '<span class="flag">' + flag + '</span>' : ""}${parcel(s.n,i)}</span>
      <strong>${s.title}</strong><span class="mono">${s.id}</span>
    </button>`;
  }).join("");
  $$(".event").forEach((b,i) => b.onclick = () => inspect(i === selected ? -1 : i));
  $("#expected").textContent = mode === "inventory" ? "Expected · 9 bolts, 8 nuts" : "Expected · Shipped, 1 email";
  inspect(-1);
  note("Select Run replay to save this sample to shared history.");
  $("#copy-text").textContent = "Copy link";
}

function inspect(i) {
  selected = i;
  $$(".event").forEach((b,n) => b.setAttribute("aria-pressed", n === selected));
  const s = plan.steps[i];
  let text = plan.note;
  if (plan.sequence === "11234") text = "The first shipment arrives twice. Should stock increase by another 12 bolts?";
  if (mode === "orders" && plan.sequence === "132") text = "Packing arrives after shipping. An ID check alone misses the late update.";
  if (s) text = "Step " + (i+1) + " · " + s.title + " · " +
      (s.duplicate ? "The protected handler skips this duplicate." :
       s.stale ? "The version check skips this late update." : "All handlers apply this event.");
  $("#explain").textContent = text;
  results(s ? s.values.map(values => ({values})) : plan.result, i+1);
}

function results(result, step = 0) {
  const stock = mode === "inventory";
  const names = stock ? ["Count every delivery","Deduplicate by SKU + ID"] :
    ["Apply every event","Filter by ID","Check ID + version"];
  $("#result-title").textContent = step ? "After event " + step + " of " + plan.steps.length : "Handler results";
  $("#results").className = mode;
  $("#results").innerHTML = result.map(({values,passed},i) => {
    const state = step ? "partial" : passed ? "pass" : "fail";
    const badge = step ? "Step " + step : icon(passed ? "check" : "cross") + (passed ? "Passed" : "Failed");
    const [a,b,bolts,nuts] = values;
    let summary;
    if (stock) {
      summary = (bolts+nuts) + (bolts+nuts === 1 ? " movement applied" : " movements applied");
      if (i) {
        const skipped = (step || plan.steps.length) - bolts - nuts;
        summary += " · " + skipped + (skipped === 1 ? " duplicate ignored" : " duplicates ignored");
      } else if (!step && !passed) {
        const delta = (v,name) => v ? (v > 0 ? "+" : "") + v + " " + name : "";
        summary += " · " + [delta(a-9,"bolts"),delta(b-8,"nuts")].filter(Boolean).join(", ");
      }
    } else summary = ["Accepts every arrival","Skips repeated event IDs","Skips repeats and older versions"][i];
    const bad = n => !step && values[n] !== catalog[mode].expected[n] ? "wrong" : "";
    return `<article class="result ${state}">
      <div class="result-top"><h3>${icon(i ? "shield" : "stack")}${names[i]}</h3>
      <span class="badge">${badge}</span></div>
      <div class="numbers"><span><b class="${bad(0)}">${stock ? a : catalog.orders.stages[a-1]}</b> ${stock ? "bolts" : ""}</span>
      <span><b class="${bad(1)}">${b}</b> ${stock ? "nuts" : b === 1 ? "email" : "emails"}</span></div>
      <p>${summary}</p>
    </article>`;
  }).join("");
}

function note(message, error = false) {
  $("#storage").innerHTML = icon("store");
  $("#storage").append(message);
  $("#storage").classList.toggle("error", error);
}

function change(key, sequence) {
  if (running) return;
  choose(key,sequence);
  history.replaceState(null,"",link(mode,plan.sequence));
}
$$("[data-mode]").forEach(b => b.onclick = () => { if (mode !== b.dataset.mode) change(b.dataset.mode); });
preset.onchange = () => change(mode,preset.value);

async function persist() {
  const r = await fetch("/api/replays", {
    method:"POST", headers:{"Content-Type":"application/json"},
    body:JSON.stringify({scenario:mode,sequence:plan.sequence}), signal:AbortSignal.timeout(12000),
  });
  if (!r.ok) throw new Error("Save failed");
  return r.json();
}

$("#run").onclick = async () => {
  if (running) return;
  running = true;
  inspect(-1);
  const buttons = $$(".event");
  const controls = [$("#run"),preset,...$$("[data-mode]"),...buttons];
  controls.forEach(el => el.disabled = true);
  $("#run-label").textContent = "Running…";
  note("Saving this sequence to shared history…");
  const pending = persist().catch(() => null);
  try {
    if (!matchMedia("(prefers-reduced-motion: reduce)").matches) {
      $("#trace").classList.add("playing");
      for (const [i,s] of plan.steps.entries()) {
        buttons[i].classList.add("active");
        results(s.values.map(values => ({values})), i+1);
        await wait(340);
        buttons[i].classList.remove("active");
        buttons[i].classList.add("done");
      }
    }
    const saved = await pending;
    results(saved?.result || plan.result);
    if (saved) {
      note("Saved to shared history · " + saved.runs + (saved.runs === 1 ? " run" : " runs") + " of this sequence");
      if (location.hash === "#history") refresh();
    } else note("Save unconfirmed. Showing local results. Check Saved runs or retry.", true);
  } finally {
    $("#trace").classList.remove("playing");
    buttons.forEach(el => el.classList.remove("active","done"));
    controls.forEach(el => el.disabled = false);
    $("#run-label").textContent = "Run replay";
    running = false;
  }
};

$("#share").onclick = async () => {
  const address = new URL(link(mode,plan.sequence), location.origin).href;
  try {
    await navigator.clipboard.writeText(address);
    $("#copy-text").textContent = "Copied";
    clearTimeout(copyTimer);
    copyTimer = setTimeout(() => { $("#copy-text").textContent = "Copy link"; },2200);
  } catch { window.prompt("Copy the replay link",address); }
};

function showRows() {
  if (!rows) return;
  const list = rows.filter(r => filter === "all" || r.scenario === filter);
  const records = $("#records");
  records.replaceChildren();
  if (!list.length) {
    records.innerHTML = '<div class="message">No saved runs here yet. <a href="#simulator">Try a replay</a></div>';
    return;
  }
  for (const row of list) {
    const key = row.scenario;
    if (!Object.hasOwn(catalog,key)) continue;
    const item = getPlan(key,row.sequence);
    if (!item) continue;
    const entry = document.createElement("a");
    entry.className = "record";
    entry.href = link(key,item.sequence);
    const date = new Date(row.saved_at).toLocaleString(undefined,{dateStyle:"medium",timeStyle:"short"});
    entry.innerHTML = `<span class="kind">${icon(key === "orders" ? "cart" : "box")}${catalog[key].title}</span>
      <div><strong>${item.label}</strong><span class="mono">${item.sequence.split("").join(" · ")}</span></div>
      <span class="tally"></span><span class="date"></span><span class="open">Open</span>`;
    entry.querySelector(".tally").textContent = row.result.filter(r => r.passed).length + "/" + row.result.length + " passed";
    entry.querySelector(".date").textContent = row.runs + (row.runs === 1 ? " run · " : " runs · ") + date;
    records.append(entry);
  }
}

async function refresh() {
  const current = ++version;
  rows = null;
  $("#records").innerHTML = '<div class="message">Loading saved runs…</div>';
  try {
    const r = await fetch("/api/replays",{cache:"no-store",signal:AbortSignal.timeout(12000)});
    if (!r.ok) throw new Error("Unavailable");
    const data = await r.json();
    if (current !== version) return;
    rows = data.replays;
    showRows();
  } catch {
    if (current === version) $("#records").innerHTML = '<div class="message">Unable to load shared history. Use Refresh to retry.</div>';
  }
}

$("#refresh").onclick = refresh;
$$("[data-filter]").forEach(b => b.onclick = () => {
  filter = b.dataset.filter;
  $$("[data-filter]").forEach(el => el.setAttribute("aria-pressed",el === b));
  showRows();
});

function route() {
  const saved = location.hash === "#history";
  $("#sim").hidden = saved;
  $("#history").hidden = !saved;
  $("#sim-link").setAttribute("aria-current",saved ? "false" : "page");
  $("#history-link").setAttribute("aria-current",saved ? "page" : "false");
  if (saved) return refresh();
  if (!running) {
    const params = new URLSearchParams(location.search);
    const key = params.get("case") === "orders" ? "orders" : "inventory";
    const seq = getPlan(key,params.get("sequence"))?.sequence || catalog[key].defaultSequence;
    if (mode !== key || plan?.sequence !== seq) choose(key,seq);
  }
}
window.addEventListener("hashchange", () => { route(); window.scrollTo(0,0); });
window.addEventListener("pageshow", e => { if (e.persisted) route(); });
route();
