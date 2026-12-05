// SPDX-License-Identifier: MIT
import {readFile} from "node:fs/promises";
import {resolve} from "node:path";
import {pathToFileURL} from "node:url";

const [packagePath, imagePath] = process.argv.slice(2);
const {createEmRunner} = await import(pathToFileURL(resolve(packagePath, "em.mjs")));
const runner = createEmRunner();
try {
    const artifact = await readFile(imagePath);
    const result = await runner.run({artifact, maxOutputBytes: 256, instructionLimit: 1000000});
    process.stdout.write(result.stdout);
    process.stderr.write(result.stderr);
    process.exitCode = result.exitCode;
} finally {
    runner.dispose();
}
