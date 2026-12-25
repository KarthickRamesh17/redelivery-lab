import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { once } from "node:events";
import { catalog } from "./lab/replay.mjs";
import { handle } from "./lab/api.mjs";
import { createLab, openStore } from "./server.mjs";

function request(body, headers = {}) {
  return new Request("http://localhost/api/replays", {
    method: "POST", headers: {"Content-Type":"application/json", ...headers},
    body: typeof body === "string" ? body : JSON.stringify(body),
  });
}
const stock = {scenario:"inventory",sequence:"11234"};
const run = async (db, input = stock) => (await handle(request(input),db)).json();
const list = async db => (await (await handle(new Request("http://localhost/api/replays"), db)).json()).replays;

test("all Java delivery plans have the expected pass counts", () => {
  for (const [key, count, pass] of [["inventory",18,[5,18]], ["orders",11,[5,9,11]]]) {
    const cases = catalog[key].cases;
    assert.equal(cases.length, count);
    assert.equal(new Set(cases.map(p => p.sequence)).size, count);
    assert.deepEqual(pass.map((_, i) => cases.filter(p => p.result[i].passed).length), pass);
  }
});

test("repeat stock receipt affects only the unguarded handler", async t => {
  const db = openStore(":memory:");
  t.after(db.close);
  assert.deepEqual((await run(db)).result, [
    {values:[21,8,3,2], passed:false}, {values:[9,8,2,2], passed:true}
  ]);
  const late = await run(db, {scenario:"orders",sequence:"132"});
  assert.deepEqual(late.result.map(r => r.values), [[2,1],[2,1],[3,1]]);
});

test("all preset writes are bounded and survive reopening a SQLite file", async t => {
  const dir = mkdtempSync(join(tmpdir(),"replay-test-"));
  const filename = join(dir,"lab.sqlite");
  let db = openStore(filename);
  t.after(() => { db.close(); rmSync(dir,{recursive:true,force:true}); });
  for (const [scenario, model] of Object.entries(catalog)) {
    for (const item of model.cases) {
      const saved = await run(db, {scenario, sequence:item.sequence});
      assert.deepEqual(saved.result,item.result);
    }
  }
  await Promise.all(Array.from({length:12}, () => run(db)));
  db.close();
  db = openStore(filename);
  const rows = await list(db);
  assert.equal(rows.length,29);
  assert.equal(rows.find(r => r.scenario === "inventory" && r.sequence === stock.sequence).runs,13);
});

test("reject unknown presets, supplied scores, oversized bodies and cross-site writes", async t => {
  const db = openStore(":memory:");
  t.after(db.close);
  for (const bad of [{...stock,result:true},{...stock,scenario:"__proto__"},
           {...stock,sequence:11234},{...stock,sequence:"12"},null,"{", " ".repeat(257)+JSON.stringify(stock)]) {
    assert.equal((await handle(request(bad),db)).status,400);
  }
  assert.equal((await handle(request(stock,{"Sec-Fetch-Site":"cross-site"}),db)).status,403);
  assert.equal((await handle(request(stock,{"Content-Type":"text/plain"}),db)).status,415);
  assert.deepEqual(await list(db),[]);
});

test("report a database outage without inventing a saved result", async () => {
  const res = await handle(request(stock), {first: () => { throw new Error("internal"); }});
  assert.equal(res.status,503);
  assert.doesNotMatch(await res.text(), /internal/);
});

test("serve the UI, store an HTTP replay and load it from shared history", async t => {
  const db = openStore(":memory:");
  const server = createLab(db);
  server.listen(0,"127.0.0.1");
  await once(server,"listening");
  t.after(() => { server.close(); db.close(); });
  const base = "http://127.0.0.1:" + server.address().port;
  const html = await (await fetch(base + "/?case=orders&sequence=132")).text();
  assert.match(html,/Event replay/);
  assert.doesNotMatch(html,/\{\{CATALOG\}\}/);
  for (const file of ["lab.css","icons.js","lab.js","favicon.svg"]) assert.equal((await fetch(base+"/"+file)).status,200);
  assert.equal((await fetch(base+"/replays.sqlite")).status,404);
  const path = base + "/api/replays";
  const saved = await fetch(path,{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(stock)});
  assert.equal(saved.status,200);
  const response = await fetch(path);
  assert.equal(response.headers.get("cache-control"),"no-store");
  assert.deepEqual((await response.json()).replays,[await saved.json()]);
});
