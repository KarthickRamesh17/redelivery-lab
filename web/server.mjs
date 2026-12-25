// Standalone local host for the same UI and replay API as the cloud demo.
// Run with Node.js 24 or newer. No npm install, tokens or cloud account.
import { DatabaseSync } from "node:sqlite";
import { createServer } from "node:http";
import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";
import { handle } from "./lab/api.mjs";
import { renderIndex } from "./lab/replay.mjs";

const read = file => readFileSync(new URL(file, import.meta.url), "utf8");
const assets = new Map([
  ["/", ["text/html", renderIndex(read("lab/index.html"))]],
  ["/lab.css", ["text/css", read("public/lab.css")]],
  ["/lab.js", ["text/javascript", read("public/lab.js")]],
  ["/icons.js", ["text/javascript", read("public/icons.js")]],
  ["/favicon.svg", ["image/svg+xml", read("public/favicon.svg")]],
]);

export function openStore(filename) {
  const file = new DatabaseSync(filename);
  try {
    file.exec("PRAGMA busy_timeout = 5000");
    file.exec("BEGIN IMMEDIATE");
    const version = file.prepare("PRAGMA user_version").get().user_version;
    if (version === 0) {
      file.exec(read("drizzle/0000_spicy_turbo.sql"));
      file.exec("PRAGMA user_version = 1");
    } else if (version !== 1) {
      throw new Error("Unknown database schema version");
    }
    file.exec("COMMIT");
  } catch (error) {
    file.close();
    throw error;
  }
  return {
    all: sql => file.prepare(sql).all(),
    first: (sql,args) => file.prepare(sql).get(...args),
    close: () => file.close(),
  };
}

export function createLab(store) {
  return createServer(async (req,res) => {
    try {
      const url = new URL(req.url, "http://localhost");
      res.setHeader("X-Content-Type-Options", "nosniff");
      res.setHeader("Referrer-Policy", "no-referrer");
      if (url.pathname === "/api/replays") {
        const options = { method:req.method, headers:req.headers };
        if (req.method === "POST") Object.assign(options, {body:req,duplex:"half"});
        const response = await handle(new Request(url,options), store);
        res.writeHead(response.status,Object.fromEntries(response.headers));
        res.end(await response.text());
        return;
      }
      const asset = assets.get(url.pathname);
      if (!asset || !["GET","HEAD"].includes(req.method)) {
        res.writeHead(404).end("Not found");
        return;
      }
      res.writeHead(200, {"Content-Type": asset[0] + "; charset=utf-8"});
      res.end(asset[1]);
    } catch {
      res.writeHead(400).end("Invalid request");
    }
  });
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  const db = openStore(process.env.REPLAY_DB || "replays.sqlite");
  const server = createLab(db);
  server.on("close", db.close);
  server.listen(Number(process.env.PORT || 8080), "127.0.0.1", () => {
    console.log("Redelivery Lab at http://127.0.0.1:" + server.address().port);
  });
}
