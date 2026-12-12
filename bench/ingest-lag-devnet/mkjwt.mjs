// mkjwt.mjs <dir>: writes <dir>/jwt.secret (random, local scratch only) and <dir>/service.jwt (HS256, role service_role).
// Nothing is printed.
import { randomBytes, createHmac } from "node:crypto";
import { writeFileSync, existsSync, readFileSync } from "node:fs";
const dir = process.argv[2];
const secretPath = `${dir}/jwt.secret`;
if (!existsSync(secretPath)) writeFileSync(secretPath, randomBytes(48).toString("hex"), { mode: 0o600 });
const secret = readFileSync(secretPath, "utf8").trim();
const b64 = (o) => Buffer.from(JSON.stringify(o)).toString("base64url");
const body = `${b64({ alg: "HS256", typ: "JWT" })}.${b64({ role: "service_role", iss: "scratch", iat: 1700000000, exp: 2000000000 })}`;
const sig = createHmac("sha256", secret).update(body).digest("base64url");
writeFileSync(`${dir}/service.jwt`, `${body}.${sig}`, { mode: 0o600 });
