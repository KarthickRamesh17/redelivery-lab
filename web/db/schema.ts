import { check, integer, primaryKey, sqliteTable, text } from "drizzle-orm/sqlite-core";
import { sql } from "drizzle-orm";

export const replays = sqliteTable("replays", {
  scenario: text("scenario").notNull(),
  sequence: text("sequence").notNull(),
  result: text("result").notNull(),
  runs: integer("runs").notNull().default(1),
  savedAt: integer("saved_at").notNull(),
}, t => [
  primaryKey({ columns: [t.scenario, t.sequence] }),
  check("known_scenario", sql`${t.scenario} IN ('inventory','orders')`),
  check("valid_sequence", sql`length(${t.sequence}) BETWEEN 3 AND 8 AND ${t.sequence} NOT GLOB '*[^1-4]*'`),
  check("positive_runs", sql`${t.runs} > 0`),
  check("result_json", sql`json_valid(${t.result})`),
]);
