// SPDX-License-Identifier: MIT
// The Python SDK replay supplies independently executed native reference cases over stdin.
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {readFile, realpath} from 'node:fs/promises';
import {resolve, sep} from 'node:path';
import {pathToFileURL} from 'node:url';

const [, , compilerPath, sdkPath] = process.argv;
const baseURL = pathToFileURL(resolve(compilerPath) + '/');
const {createCompiler, getCompilerCapabilities} = await import(new URL('ack.mjs', baseURL));
const {createEmRunner} = await import(new URL('em.mjs', baseURL));
const capabilities = await getCompilerCapabilities({baseURL});
assert.equal(capabilities.targetDetails.em44?.pascalCProviderVersion, 1, 'EM44 needs Pascal C provider v1');
const root = await realpath(sdkPath);
async function member(path) {
    const absolute = await realpath(resolve(root, path));
    assert.ok(absolute.startsWith(root + sep), 'SDK member outside extracted directory');
    return readFile(absolute, 'utf8');
}
const routePath = 'abi/pascal/crc16-em44-c89.json';
const manifest = await member(routePath);
assert.equal(manifest, await readFile(new URL('../../' + routePath, import.meta.url), 'utf8'));
const route = JSON.parse(manifest);
const files = {};
for (const [name, path] of Object.entries(route.compilerFiles)) {
    files[name] = await member(path);
}
const fixtureIncludes = {};
for (const path of ['pascal/core/crc16-type.p.inc', 'bindings/ack/crc16-external.p.inc']) {
    fixtureIncludes[path.split('/').pop()] = await member(path);
}
const chunks = [];
for await (const chunk of process.stdin) chunks.push(chunk);
const cases = JSON.parse(Buffer.concat(chunks));
const compiler = createCompiler({baseURL});
const runner = createEmRunner({baseURL});
try {
    for (const {name, source, imageSha256, expected} of cases) {
        const input = {...files, ...(name === 'guards' ? fixtureIncludes : {}), 'checksum.p': source};
        const result = await compiler.compile({...route.compilerRequest, files: input});
        assert.deepEqual(result.pascalProvider, route.compilerRequest.pascalProvider);
        assert.equal(createHash('sha256').update(result.artifact).digest('hex'), imageSha256, name);
        const run = await runner.run({artifact: result.artifact});
        assert.equal(run.exitCode, 0);
        assert.equal(run.model, 'em44');
        assert.equal(Buffer.from(run.stdout).toString(), expected);
        assert.equal(run.stderr.byteLength, 0);
    }
    const {pascalProvider, ...withoutProvider} = route.compilerRequest;
    await assert.rejects(compiler.compile({...withoutProvider, files}), /Unresolved references[\s\S]+clcrcstep/);
    await assert.rejects(compiler.compile({...route.compilerRequest, files, pascalProvider: {...pascalProvider, model: 'em22'}}), /EM44/);
    console.log('Public ACK worker reproduced all four native images and refused absent and wrong-model providers.');
} finally {
    runner.dispose();
    compiler.dispose();
}
