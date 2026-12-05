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
    for (const directory of ['overlay', 'packages']) {
        const installedPath = path.join(args.brickwright, directory, 'scratch-gui/src/lib/crisplib-worker.js');
        const installed = await fs.readFile(installedPath, 'utf8');
        assert.equal(installed, sources.get('/crisplib-worker.js'), installedPath + ' differs from this build');
    }
}
const fixtures = {};
for (const [name, file] of Object.entries({
    core: path.join(args.skulpt, 'skulpt.min.js'),
    stdlib: path.join(args.skulpt, 'skulpt-stdlib.js'),
    javascript: path.join(root, 'tests/brickwright/check.js'),
    python: path.join(root, 'tests/brickwright/check.py'),
    searchJs: path.join(root, 'tests/search-brickwright/check.js'),
    searchPy: path.join(root, 'tests/search-brickwright/check.py'),
    sortJs: path.join(root, 'tests/sort-brickwright/check.js'),
    sortPy: path.join(root, 'tests/sort-brickwright/check.py'),
    prngJs: path.join(root, 'tests/prng-brickwright/check.js'),
    prngPy: path.join(root, 'tests/prng-brickwright/check.py'),
    gcdJs: path.join(root, 'tests/gcd-brickwright/check.js'),
    gcdPy: path.join(root, 'tests/gcd-brickwright/check.py'),
    jsonJs: path.join(root, 'tests/json-brickwright/check.js'),
    jsonPy: path.join(root, 'tests/json-brickwright/check.py'),
    hexJs: path.join(root, 'tests/hex-brickwright/check.js'),
    hexPy: path.join(root, 'tests/hex-brickwright/check.py')
})) fixtures[name] = await fs.readFile(file, 'utf8');
const vectorFile = await fs.readFile(path.join(root, 'tests/vectors/search.tsv'), 'utf8');
const vectors = vectorFile.trimEnd().split('\n').slice(1).map(line => {
    const [, items, key, position, found] = line.split('\t');
    return [items ? items.split(',').map(Number) : [], Number(key), Number(position), Number(found)];
});
fixtures.searchJs = 'const vectors = ' +
    JSON.stringify(vectors.map(([a, k, p, f]) => [a, k, p, Boolean(f)])) + ';\n' + fixtures.searchJs;
fixtures.searchPy = 'vectors = ' + JSON.stringify(vectors) + '\n' + fixtures.searchPy;
const sortFile = await fs.readFile(path.join(root, 'tests/vectors/sort.tsv'), 'utf8');
const parseItems = field => field ? field.split(',').map(Number) : [];
const sortVectors = sortFile.split('\n').slice(1).filter(Boolean).map(line => {
    const [, input, first, limit, output] = line.split('\t');
    return [parseItems(input), Number(first), Number(limit), parseItems(output)];
});
fixtures.sortJs = 'const vectors = ' + JSON.stringify(sortVectors) + ';\n' + fixtures.sortJs;
fixtures.sortPy = 'vectors = ' + JSON.stringify(sortVectors) + '\n' + fixtures.sortPy;
const prngFile = await fs.readFile(path.join(root, 'tests/vectors/prng.tsv'), 'utf8');
const prngVectors = prngFile.trimEnd().split('\n').slice(1).map(line => line.split('\t').map(Number));
fixtures.prngJs = 'const vectors = ' + JSON.stringify(prngVectors) + ';\n' + fixtures.prngJs;
fixtures.prngPy = 'vectors = ' + JSON.stringify(prngVectors) + '\n' + fixtures.prngPy;
const gcdFile = await fs.readFile(path.join(root, 'tests/vectors/gcd.tsv'), 'utf8');
const gcdVectors = gcdFile.trimEnd().split('\n').slice(1).map(line => line.split('\t').slice(1).map(Number));
fixtures.gcdJs = 'const vectors = ' + JSON.stringify(gcdVectors) + ';\n' + fixtures.gcdJs;
fixtures.gcdPy = 'vectors = ' + JSON.stringify(gcdVectors) + '\n' + fixtures.gcdPy;
const hexFile = await fs.readFile(path.join(root, 'tests/vectors/hex.tsv'), 'utf8');
const hexVectors = hexFile.split('\n').slice(1).filter(Boolean).map(line => {
    const [name, input, capacity, status, output] = line.split('\t');
    return [name, Buffer.from(input, 'hex').toString('latin1'), Number(capacity), Number(status),
        [...Buffer.from(output, 'hex')]];
});
// Escape controls for both source languages (JSON uses \u0000 for NUL).
fixtures.hexJs = 'const hexVectors = ' + JSON.stringify(hexVectors) + ';\n' + fixtures.hexJs;
fixtures.hexPy = 'hex_vectors = ' + JSON.stringify(hexVectors) + '\n' + fixtures.hexPy;
const jsonFile = await fs.readFile(path.join(root, 'tests/vectors/json.tsv'), 'utf8');
const jsonVectors = jsonFile.trimEnd().split('\n').slice(1).map(line => {
    const [name, source, capacity, result] = line.split('\t');
    return [name, Buffer.from(source, 'hex').toString('latin1'), Number(capacity), Number(result)];
});
fixtures.jsonJs = 'const jsonVectors = ' + JSON.stringify(jsonVectors) + ';\n' + fixtures.jsonJs;
fixtures.jsonPy = 'json_vectors = ' + JSON.stringify(jsonVectors) + '\n' + fixtures.jsonPy;
function fixtureOutput(name) {
    if (name === 'javascript' || name === 'python') return '65535 10673 51700\n51700 51074\n';
    return name.slice(0, -2) + ' OK\n';
}
const {chromium} = await import(args.playwright ?
    pathToFileURL(path.resolve(args.playwright)).href : 'playwright');
const browser = await chromium.launch({executablePath: args.browser, headless: true});
try {
    const context = await browser.newContext();
    const page = await context.newPage();
    await page.route('http://crisplib.test/**', async route => {
        const resource = new URL(route.request().url()).pathname;
        if (resource === '/') return route.fulfill({body: '<title>CrispLib worker fixture</title>', contentType: 'text/html'});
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
        for (const [name, source] of [
            ['javascript', javascript], ['python', python], ['searchJs', javascript], ['searchPy', python],
            ['sortJs', javascript], ['sortPy', python], ['prngJs', javascript], ['prngPy', python],
            ['hexJs', javascript], ['hexPy', python], ['jsonJs', javascript], ['jsonPy', python],
            ['gcdJs', javascript], ['gcdPy', python]
        ]) {
            for (let attempt = 0; attempt < 2; ++attempt) {
                const session = sessions.createCodeExecutionSession({
                    workerSource: source, code: fixtures[name], timeoutMs: 15000
                });
                results.push({name, result: await session.promise});
            }
        }
        return results;
    }, {fixtures, integrated: !!args.integrated});
    for (const {name, result} of results) {
        assert.equal(result.status, 'completed', JSON.stringify(result));
        const expected = fixtureOutput(name);
        assert.equal(result.output, expected, name);
    }
    if (process.env.CRISPLIB_EVIDENCE) {
        for (const [language, fixture] of [['javascript', 'check.js'], ['python', 'check.py']]) {
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.gcd',
                'brickwright-' + language, 'c/core/gcd.c', 'tests/gcd-brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.json',
                'brickwright-' + language, 'c/core/json.c', 'tests/json-brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.hex',
                'brickwright-' + language, 'c/core/hex.c', 'tests/hex-brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.prng',
                'brickwright-' + language, 'c/core/prng.c', 'tests/prng-brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.sort',
                'brickwright-' + language, 'c/core/sort.c', 'tests/sort-brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.search',
                'brickwright-' + language, 'c/core/search.c', 'tests/search-brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.crc16',
                'brickwright-' + language, 'c/core/crc16.c', 'tests/brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
        }
    }
    console.log('Brickwright offline JavaScript and Skulpt passed seven modules in ' + results.length + ' fresh workers; Chromium ' + browser.version());
} finally {
    await browser.close();
}
