import { env } from "cloudflare:workers";
import { handle } from "../../../lab/api.mjs";

export const dynamic = "force-dynamic";
async function replays(request: Request) {
  return handle(request, {
    all: async (sql: string) => (await env.DB!.prepare(sql).all()).results,
    first: (sql: string, args: (string | number)[]) => env.DB!.prepare(sql).bind(...args).first(),
  });
}
export { replays as GET, replays as POST };
