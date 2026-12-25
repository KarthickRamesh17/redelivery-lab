import { renderIndex } from "../lab/replay.mjs";
import template from "../lab/index.html?raw";

export function GET() {
  return new Response(renderIndex(template), { headers: {
    "Content-Type": "text/html; charset=UTF-8",
    "Cache-Control": "no-cache",
    "Referrer-Policy": "no-referrer",
    "X-Content-Type-Options": "nosniff",
  } });
}
