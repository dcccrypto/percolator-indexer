// mkjwt.mjs <dir>: writes <dir>/jwt.secret (random, local scratch only) and <dir>/{service_role,authenticated}.jwt
// (HS256). Nothing is printed. Scratch-only keys for a throwaway local PostgREST.
import { randomBytes, createHmac } from "node:crypto";
import { writeFileSync, existsSync, readFileSync } from "node:fs";
const dir = process.argv[2];
const secretPath = `${dir}/jwt.secret`;
if (!existsSync(secretPath)) writeFileSync(secretPath, randomBytes(48).toString("hex"), { mode: 0o600 });
const secret = readFileSync(secretPath, "utf8").trim();
const b64 = (o) => Buffer.from(JSON.stringify(o)).toString("base64url");
for (const role of ["service_role", "authenticated"]) {
  const claims = { role, iss: "scratch", iat: 1700000000, exp: 2000000000 };
  if (role === "authenticated") claims.sub = "00000000-0000-0000-0000-000000000001";
  const body = `${b64({ alg: "HS256", typ: "JWT" })}.${b64(claims)}`;
  const sig = createHmac("sha256", secret).update(body).digest("base64url");
  writeFileSync(`${dir}/${role}.jwt`, `${body}.${sig}`, { mode: 0o600 });
}
