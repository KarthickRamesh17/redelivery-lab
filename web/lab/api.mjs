import { findCase } from "./replay.mjs";

const read = `SELECT scenario, sequence, result, runs, saved_at
              FROM replays ORDER BY saved_at DESC, scenario, sequence LIMIT 29`;
const save = `INSERT INTO replays(scenario, sequence, result, saved_at) VALUES(?, ?, ?, ?)
              ON CONFLICT(scenario, sequence) DO UPDATE SET
                result = excluded.result, runs = replays.runs + 1,
                saved_at = max(replays.saved_at, excluded.saved_at)
              RETURNING scenario, sequence, result, runs, saved_at`;

function reply(body, status = 200) {
  return Response.json(body, { status, headers: {
    "cache-control": "no-store", "x-content-type-options": "nosniff",
  } });
}

function hydrate(row) { return { ...row, result: JSON.parse(row.result) }; }

async function input(request) {
  const reader = request.body?.getReader();
  if (!reader) return null;
  const bytes = new Uint8Array(256);
  let used = 0;
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      if (value.length + used > bytes.length) {
        await reader.cancel();
        return null;
      }
      bytes.set(value, used);
      used += value.length;
    }
    return JSON.parse(new TextDecoder().decode(bytes.subarray(0, used)));
  } catch {
    return null;
  } finally {
    reader.releaseLock();
  }
}

export async function handle(request, db) {
  try {
    if (request.method === "GET") {
      const rows = await db.all(read);
      return reply({ replays: rows.map(hydrate) });
    }
    if (request.method !== "POST") return reply({ error: "Use GET or POST." }, 405);
    if (request.headers.get("sec-fetch-site") === "cross-site")
      return reply({ error: "Cross-site writes are disabled." }, 403);
    if (request.headers.get("content-type")?.split(";")[0].trim() !== "application/json")
      return reply({ error: "Send JSON." }, 415);
    const data = await input(request);
    const plan = findCase(data?.scenario, data?.sequence);
    if (!plan || Object.keys(data).length !== 2)
      return reply({ error: "Select a built-in scenario and sequence." }, 400);
    // The server owns scores and timestamps. One atomic upsert per valid request.
    const row = await db.first(save, [data.scenario, plan.sequence, JSON.stringify(plan.result), Date.now()]);
    return reply(hydrate(row));
  } catch {
    return reply({ error: "Replay storage is temporarily unavailable." }, 503);
  }
}
