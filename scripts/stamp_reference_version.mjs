// The source tag precedes upstream's version bump. Their release jobs stamp
// these manifests before building. Do the same inside CI's disposable checkout
// so that even a server run directly from bin.ts reports the released version.
import fs from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";

const root = path.resolve(process.argv[2]);
const version = process.argv[3];
if (!/^\d+\.\d+\.\d+$/.test(version)) throw new Error("Expected a stable release number");
const { releasePackageFiles } = await import(
  pathToFileURL(path.join(root, "scripts/lib/tagged-source-version.ts"))
);
for (const file of releasePackageFiles) {
  const manifest = path.join(root, file);
  const contents = fs.readFileSync(manifest, "utf8");
  const previous = JSON.parse(contents).version;
  if (previous === version) continue;
  const updated = contents.replace(`"version": "${previous}"`, `"version": "${version}"`);
  if (JSON.parse(updated).version !== version) throw new Error(`Could not stamp ${file}`);
  fs.writeFileSync(manifest, updated);
}
