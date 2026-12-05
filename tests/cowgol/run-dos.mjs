// SPDX-License-Identifier: MIT
import {readFile} from "node:fs/promises";
import {resolve} from "node:path";
import {pathToFileURL} from "node:url";

const [guiPath, imagePath] = process.argv.slice(2);
const benchPath = resolve(guiPath, "src/lib/bw-debug/i8086-dos-bench.js");
const {createI8086DosBench} = await import(pathToFileURL(benchPath));
const bytes = await readFile(imagePath);
let output = "";
const bench = await createI8086DosBench({
    bytes, format: "com", variant: "8086", onChar: ch => { output += ch; }
});
for (let steps = 0; steps < 1000000 && !bench.terminated; steps++) {
    bench.step();
}
if (!bench.terminated || bench.exitCode !== 0) {
    throw new Error(`DOS program failed to terminate normally; exit code ${bench.exitCode}`);
}
process.stdout.write(output);
