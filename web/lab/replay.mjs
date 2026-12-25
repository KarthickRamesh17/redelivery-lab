// Match Replay.java's one-based event numbers and deterministic plan order.
const movements = [
  ["BOLT", 12, "shipment-1"], ["NUT", 6, "shipment-1"],
  ["BOLT", -3, "sale-2"], ["NUT", 2, "return-3"],
];
const stages = ["Created", "Packed", "Shipped"];

function plans(stock) {
  const base = stock ? "1234" : "123";
  const names = stock ? ["bolt shipment", "nut shipment", "sale", "return"] :
    ["creation", "packing", "shipping"];
  const cases = [];
  function add(sequence, label, note) { cases.push({ sequence, label, note }); }
  add(base, "Original order", "Every event arrives once in its original order.");
  for (let i = 0; i < base.length; i++) {
    for (let j = i + 1; j <= base.length; j++) {
      const immediate = i + 1 === j;
      const name = immediate ? "Duplicate " + names[i] : "Repeat #" + (i + 1) + " after #" + j;
      add(base.slice(0, j) + base[i] + base.slice(j), name, "Event #" + (i + 1) +
        " arrives again " + (immediate ? "immediately." : "after event #" + j + "."));
    }
  }
  add(base + base, "Replay entire batch", "The consumer receives the full batch twice.");
  if (stock) for (let i = 1; i < base.length - 1; i++) {
    add(base + base.slice(i), "Retry batch from #" + (i + 1),
        "A partial checkpoint causes a retry from event #" + (i + 1) + ".");
  }
  for (let i = 1; i < base.length; i++) {
    const next = [...base];
    [next[i - 1], next[i]] = [next[i], next[i - 1]];
    add(next.join(""), "Swap #" + i + " and #" + (i + 1), "Two adjacent events arrive out of order.");
  }
  add([...base].reverse().join(""), "Reverse order", "The last event arrives first. Each event arrives once.");
  return cases;
}

function simulate(stock, sequence) {
  const seen = new Set();
  const states = stock ? [[0,0,0,0], [0,0,0,0]] : [[0,0], [0,0], [0,0]];
  return [...sequence].map(Number).map(n => {
    let id, title, duplicate, stale = false;
    if (stock) {
      const [sku, delta, movement] = movements[n - 1];
      id = movement;
      title = sku + " " + (delta > 0 ? "+" : "") + delta;
      const key = sku + "/" + id;
      const index = sku === "BOLT" ? 0 : 1;
      duplicate = seen.has(key);
      states.forEach((state, i) => {
        if (i && duplicate) return;
        state[index] += delta;
        state[index + 2]++;
      });
      seen.add(key);
    } else {
      id = "evt-" + "abc"[n - 1];
      title = stages[n - 1];
      duplicate = seen.has(id);
      stale = !duplicate && n <= states[2][0];
      states.forEach((state, i) => {
        if ((i > 0 && duplicate) || (i === 2 && stale)) return;
        state[0] = n;
        if (n === 3) state[1]++;
      });
      seen.add(id);
    }
    return { n, title, id, duplicate, stale, values: states.map(state => state.slice()) };
  });
}

export const catalog = Object.fromEntries(["inventory", "orders"].map(scenario => {
  const stock = scenario === "inventory";
  const expected = stock ? [9, 8, 2, 2] : [3, 1];
  const cases = plans(stock).map(plan => {
    const steps = simulate(stock, plan.sequence);
    const result = steps.at(-1).values.map(values => ({
      values, passed: values.every((v, i) => v === expected[i]),
    }));
    return { ...plan, steps, result };
  });
  return [scenario, { expected, cases, defaultSequence: stock ? "11234" : "132",
    title: stock ? "Inventory" : "Orders", stages }];
}));

export function findCase(scenario, sequence) {
  if (typeof scenario !== "string" || !Object.hasOwn(catalog, scenario)) return undefined;
  return catalog[scenario].cases.find(p => p.sequence === sequence);
}

export function renderIndex(template) {
  return template.replace("{{CATALOG}}", JSON.stringify(catalog).replaceAll("<", "\\u003c"));
}
