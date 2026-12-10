// mkjwt.mjs <dir>: random local-only HS256 secret + anon / authenticated / service_role tokens. Prints nothing.
import { randomBytes, createHmac } from "node:crypto";
import { writeFileSync, existsSync, readFileSync } from "node:fs";
const dir = process.argv[2];
const sp = `${dir}/jwt.secret`;
if (!existsSync(sp)) writeFileSync(sp, randomBytes(48).toString("hex"), { mode: 0o600 });
const secret = readFileSync(sp, "utf8").trim();
const b64 = (o) => Buffer.from(JSON.stringify(o)).toString("base64url");
for (const role of ["anon", "authenticated", "service_role"]) {
  const claims = { role, iss: "scratch", iat: 1700000000, exp: 2000000000,
    ...(role === "authenticated" ? { sub: "00000000-0000-0000-0000-000000000001", aud: "authenticated" } : {}) };
  const body = `${b64({ alg: "HS256", typ: "JWT" })}.${b64(claims)}`;
  const sig = createHmac("sha256", secret).update(body).digest("base64url");
  writeFileSync(`${dir}/${role}.jwt`, `${body}.${sig}`, { mode: 0o600 });
}
