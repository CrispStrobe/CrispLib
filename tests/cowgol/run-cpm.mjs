// SPDX-License-Identifier: MIT
import {readFile} from "node:fs/promises";
import {resolve} from "node:path";
import {pathToFileURL} from "node:url";

const [packagePath, imagePath] = process.argv.slice(2);
const {createCpmRunner} = await import(pathToFileURL(resolve(packagePath, "cpm.mjs")));
const runner = createCpmRunner();
try {
    const artifact = await readFile(imagePath);
    const result = await runner.run({artifact, maxSteps: 1000000, maxOutputBytes: 256});
    if (result.exitCode !== 0 || result.stderr.length || result.cpu !== "8080") {
        throw new Error(`CP/M runner returned ${result.exitCode}: ${new TextDecoder().decode(result.stderr)}`);
    }
    process.stdout.write(result.stdout);
} finally {
    runner.dispose();
}
