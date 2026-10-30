// Stamps dist with a digest of the client sources so the supervisor can refuse a stale build.
// The digest must match oracle.runtime_assets.frontend_source_hash byte for byte.
import { createHash } from "node:crypto";
import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, relative, sep } from "node:path";
import { fileURLToPath } from "node:url";

const webRoot = join(dirname(fileURLToPath(import.meta.url)), "..");

function sourceFiles(directory) {
  return readdirSync(directory, { withFileTypes: true }).flatMap((entry) => {
    const path = join(directory, entry.name);
    if (entry.isDirectory()) return sourceFiles(path);
    return entry.isFile() ? [relative(webRoot, path).split(sep).join("/")] : [];
  });
}

function sha256Hex(content) {
  return createHash("sha256").update(content).digest("hex");
}

const sources = [
  "package-lock.json",
  ...sourceFiles(join(webRoot, "src")),
].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
const lines = sources
  .map((path) => `${path}\n${sha256Hex(readFileSync(join(webRoot, path)))}\n`)
  .join("");
const stamp = {
  format: 1,
  source_sha256: sha256Hex(Buffer.from(lines, "utf8")),
};
writeFileSync(
  join(webRoot, "dist", ".oracle-build.json"),
  `${JSON.stringify(stamp)}\n`,
);
