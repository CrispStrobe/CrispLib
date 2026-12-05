// SPDX-License-Identifier: MIT
// Run the real Brickwright Code-tab session and worker builders in a browser.
import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import fs from 'node:fs/promises';
import path from 'node:path';
import {tmpdir} from 'node:os';
import {parseArgs} from 'node:util';
import {fileURLToPath, pathToFileURL} from 'node:url';

const {values: args} = parseArgs({options: {
    brickwright: {type: 'string'}, sdk: {type: 'string'}, skulpt: {type: 'string'},
    cc: {type: 'string'}, playwright: {type: 'string'}, browser: {type: 'string'}, integrated: {type: 'boolean'}
}});
if (!args.brickwright || !args.skulpt || !args.sdk) {
    throw new Error('Supply --brickwright CHECKOUT --skulpt SKULPT_DIST --sdk GENERATED_MODULE');
}
const root = fileURLToPath(new URL('../', import.meta.url));
if (process.env.CRISPLIB_EVIDENCE) {
    const temporary = await fs.mkdtemp(path.join(tmpdir(), 'crisplib-worker-proof-'));
    try {
        const output = path.join(temporary, 'rebuilt.mjs');
        const cc = args.cc || process.env.WASM_CC || 'clang';
        execFileSync('python3', [path.join(root, 'tools/build-worker-sdk.py'), '--cc', cc, output]);
        const rebuilt = await fs.readFile(output);
        assert.ok(rebuilt.equals(await fs.readFile(args.sdk)),
            'Worker SDK differs from a fresh build. Use the same Wasm compiler via --cc or WASM_CC.');
    } finally {
        await fs.rm(temporary, {recursive: true, force: true});
    }
}
const gui = path.join(args.brickwright, 'overlay/scratch-gui/src/lib');
const sources = new Map();
for (const [name, file] of Object.entries({
    'session.js': path.join(gui, 'code-execution-session.js'),
    'workers.js': path.join(gui, 'code-execution-workers.js'),
    'crisplib-worker.js': args.sdk
})) sources.set('/' + name, await fs.readFile(file, 'utf8'));
if (args.integrated) {
    const installed = await fs.readFile(path.join(gui, 'crisplib-worker.js'), 'utf8');
    assert.equal(installed, sources.get('/crisplib-worker.js'), 'Downstream SDK differs from this build');
}
const fixtures = {};
for (const [name, file] of Object.entries({
    core: path.join(args.skulpt, 'skulpt.min.js'),
    stdlib: path.join(args.skulpt, 'skulpt-stdlib.js'),
    javascript: path.join(root, 'tests/brickwright/check.js'),
    python: path.join(root, 'tests/brickwright/check.py')
})) fixtures[name] = await fs.readFile(file, 'utf8');
const {chromium} = await import(args.playwright ?
    pathToFileURL(path.resolve(args.playwright)).href : 'playwright');
const browser = await chromium.launch({executablePath: args.browser, headless: true});
try {
    const context = await browser.newContext();
    const page = await context.newPage();
    await page.route('http://crisplib.test/**', async route => {
        const resource = new URL(route.request().url()).pathname;
        if (resource === '/') return route.fulfill({body: '<title>CRC16 fixture</title>', contentType: 'text/html'});
        if (!sources.has(resource)) return route.abort();
        await route.fulfill({body: sources.get(resource), contentType: 'text/javascript'});
    });
    await page.goto('http://crisplib.test/');
    await page.evaluate(async () => {
        globalThis.modules = await Promise.all([import('/session.js'), import('/workers.js'),
            import('/crisplib-worker.js')]);
    });
    await context.setOffline(true);
    const results = await page.evaluate(async ({fixtures, integrated}) => {
        const [sessions, workers, sdk] = globalThis.modules;
        let javascript = workers.JAVASCRIPT_WORKER_SOURCE;
        let stdlib = fixtures.stdlib;
        if (!integrated) {
            javascript = sdk.CRISPLIB_WORKER_SOURCE + '\n' + javascript;
            stdlib += '\n;' + sdk.CRISPLIB_WORKER_SOURCE + '\n' + sdk.CRISPLIB_SKULPT_SOURCE;
        }
        const python = workers.createPythonWorkerSource({core: fixtures.core, stdlib});
        const results = [];
        for (const [language, source] of [['javascript', javascript], ['python', python]]) {
            for (let attempt = 0; attempt < 2; ++attempt) {
                const session = sessions.createCodeExecutionSession({
                    workerSource: source, code: fixtures[language], timeoutMs: 15000
                });
                results.push({language, result: await session.promise});
            }
        }
        return results;
    }, {fixtures, integrated: !!args.integrated});
    for (const {language, result} of results) {
        assert.equal(result.status, 'completed', JSON.stringify(result));
        assert.equal(result.output, '65535 10673 51700\n51700 51074\n', language);
    }
    if (process.env.CRISPLIB_EVIDENCE) {
        for (const [language, fixture] of [['javascript', 'check.js'], ['python', 'check.py']]) {
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.crc16',
                'brickwright-' + language, 'c/core/crc16.c', 'tests/brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
        }
    }
    console.log('Brickwright offline JavaScript and Skulpt passed in four fresh workers; Chromium ' + browser.version());
} finally {
    await browser.close();
}
