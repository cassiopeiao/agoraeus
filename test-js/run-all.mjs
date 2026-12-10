import { spawnSync } from "node:child_process";

const local = [
  "test.mjs",
  "input.mjs",
  "typed-input.mjs",
  "typed-input-unreliable.mjs",
  "long-values.mjs",
  "patch.mjs",
  "validation.mjs",
  "reconnect.mjs",
  "stress.mjs",
];
const cross = ["cross.mjs", "cross-reconnect.mjs"];
const suites = process.env.CROSS === "1" ? [...local, ...cross] : local;

let failed = 0;
for (const file of suites) {
  const result = spawnSync(process.execPath, [file], { stdio: "inherit" });
  if (result.status !== 0) {
    failed += 1;
    console.error(`FAILED ${file} (exit ${result.status})`);
  }
}
if (failed) {
  console.error(`${failed} compatibility test(s) failed`);
  process.exit(1);
}
console.log(`ok: ${suites.length} official-SDK compatibility test(s)`);
