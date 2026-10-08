// browser.ts: plays the person's browser for the Worker's sign-in pages (no real browser, no real Google).
// browse(url, opts) follows redirects by hand with a cookie jar, submits the provider form and (if shown) the
// workspace picker, and stops at the redirect to the daemon's loopback /cb (which it also requests), or at a
// terminal page (no workspace, removed, refusal), which is returned so the scenario can assert on it.
export type BrowseResult = { final: "callback" | "page"; status: number; url: string; text: string; trail: string[] };
export async function browse(start: string, o: { workspace?: string; origin: string } ): Promise<BrowseResult> {
  const jar = new Map<string, string>(); const trail: string[] = [];
  const cookie = () => [...jar].map(([k, v]) => `${k}=${v}`).join("; ");
  const take = (r: Response) => { for (const c of r.headers.getSetCookie()) { const [kv, ...attrs] = c.split(";"); const i = kv.indexOf("="); const k = kv.slice(0, i), v = kv.slice(i + 1);
    if (/max-age=0/i.test(attrs.join(";")) || v === "") jar.delete(k); else jar.set(k, v); } };
  let url = start, method = "GET", body: string | undefined;
  for (let step = 0; step < 20; step++) {
    trail.push(`${method} ${url.replace(/code=[^&]+/, "code=…").replace(/state=[^&]+/, "state=…")}`);
    const r = await fetch(url, { method, body, redirect: "manual", headers: { cookie: cookie(), origin: o.origin, referer: o.origin + "/", ...(body ? { "content-type": "application/x-www-form-urlencoded" } : {}) } });
    take(r);
    if (r.status >= 300 && r.status < 400) {
      const next = new URL(r.headers.get("location")!, url).toString(); method = "GET"; body = undefined;
      if (/^http:\/\/127\.0\.0\.1:\d+\/cb\?/.test(next) && !next.startsWith(o.origin)) {
        // the redirect to the daemon's loopback listener: this is the browser's last step
        const cb = await fetch(next); trail.push(`GET ${next.replace(/code=[^&]+/, "code=…").replace(/state=[^&]+/, "state=…")} -> ${cb.status}`);
        return { final: "callback", status: cb.status, url: next, text: await cb.text(), trail };
      }
      url = next; continue;
    }
    const text = await r.text();
    const form = text.match(/<form[^>]*method="post"[^>]*action="([^"]+)"/i) ?? text.match(/<form[^>]*action="([^"]+)"[^>]*method="post"/i);
    if (!form) return { final: "page", status: r.status, url, text, trail };
    const fields = new URLSearchParams(); for (const m of text.matchAll(/<input type="hidden" name="([^"]+)" value="([^"]*)"/g)) fields.set(m[1], m[2].replace(/&quot;/g, '"').replace(/&amp;/g, "&").replace(/&lt;/g, "<").replace(/&gt;/g, ">"));
    if (form[1].startsWith("/authorize/provider")) fields.set("provider", "google");
    else if (form[1].startsWith("/select")) {
      const names = [...text.matchAll(/name="workspace" value="([^"]+)"/g)].map((m) => m[1]);
      fields.set("workspace", o.workspace && names.includes(o.workspace) ? o.workspace : names[0]);
    }
    method = "POST"; url = new URL(form[1], url).toString(); body = fields.toString();
  }
  throw new Error("browse: too many steps: " + trail.join(" | "));
}
