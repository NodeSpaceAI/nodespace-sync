// Prints the HS256 anon-role JWT the local PostgREST accepts (signed with the throwaway JWT_SECRET).
import { createHmac } from "node:crypto";
export function sign(claims: object, secret: string): string {
  const b = (o: object) => Buffer.from(JSON.stringify(o)).toString("base64url");
  const h = b({ alg: "HS256", typ: "JWT" }), p = b(claims);
  return `${h}.${p}.${createHmac("sha256", secret).update(`${h}.${p}`).digest("base64url")}`;
}
if (import.meta.main) {
  console.log(sign({ role: "anon", iss: "e2e", ...(process.env.DEV ? { dev: process.env.DEV } : {}), exp: Math.floor(Date.now() / 1000) + 86400 * 30 }, process.env.JWT_SECRET!));
}
