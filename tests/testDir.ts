// Temporary folders for tests. Use testDir() instead of fs.mkdtempSync: the folder and what is in it are removed after the
// last test of the file that made it. A run that is killed gets no chance to do that.
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterAll } from "vitest";

const made: string[] = [];
afterAll(() => {
  for (const dir of made.splice(0)) fs.rmSync(dir, { recursive: true, force: true });
});

/** A new empty folder in the system's temporary folder, named `prefix` and six random characters. */
export function testDir(prefix: string): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  made.push(dir);
  return dir;
}
