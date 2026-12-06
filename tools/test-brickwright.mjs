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
for (const notice of ['LICENSE', 'vendor/jsmn/LICENSE', 'vendor/inih/LICENSE.txt']) {
    const requiredText = await fs.readFile(path.join(root, notice), 'utf8');
    assert.ok(sources.get('/crisplib-worker.js').includes(requiredText), 'Missing worker SDK notice: ' + notice);
}
if (args.integrated) {
    for (const directory of ['overlay', 'packages']) {
        const installedPath = path.join(args.brickwright, directory, 'scratch-gui/src/lib/crisplib-worker.js');
        const installed = await fs.readFile(installedPath, 'utf8');
        assert.equal(installed, sources.get('/crisplib-worker.js'), installedPath + ' differs from this build');
    }
}
const fixtures = {};
for (const [name, file] of Object.entries({
    bcd_decodeJs: path.join(root, 'tests/bcd_decode-brickwright/check.js'),
    bcd_decodePy: path.join(root, 'tests/bcd_decode-brickwright/check.py'),
    core: path.join(args.skulpt, 'skulpt.min.js'),
    stdlib: path.join(args.skulpt, 'skulpt-stdlib.js'),
    javascript: path.join(root, 'tests/brickwright/check.js'),
    python: path.join(root, 'tests/brickwright/check.py'),
    searchJs: path.join(root, 'tests/search-brickwright/check.js'),
    searchPy: path.join(root, 'tests/search-brickwright/check.py'),
    sortJs: path.join(root, 'tests/sort-brickwright/check.js'),
    sortPy: path.join(root, 'tests/sort-brickwright/check.py'),
    popcount16Js: path.join(root, 'tests/popcount16-brickwright/check.js'),
    popcount16Py: path.join(root, 'tests/popcount16-brickwright/check.py'),
    prngJs: path.join(root, 'tests/prng-brickwright/check.js'),
    prngPy: path.join(root, 'tests/prng-brickwright/check.py'),
    crc8Js: path.join(root, 'tests/crc8-brickwright/check.js'),
    crc8Py: path.join(root, 'tests/crc8-brickwright/check.py'),
    calendarJs: path.join(root, 'tests/calendar-brickwright/check.js'),
    calendarPy: path.join(root, 'tests/calendar-brickwright/check.py'),
    ceildivJs: path.join(root, 'tests/ceildiv-brickwright/check.js'),
    ceildivPy: path.join(root, 'tests/ceildiv-brickwright/check.py'),
    isqrtJs: path.join(root, 'tests/isqrt-brickwright/check.js'),
    isqrtPy: path.join(root, 'tests/isqrt-brickwright/check.py'),
    gcdJs: path.join(root, 'tests/gcd-brickwright/check.js'),
    gcdPy: path.join(root, 'tests/gcd-brickwright/check.py'),
    hex_encodeJs: path.join(root, 'tests/hex_encode-brickwright/check.js'),
    hex_encodePy: path.join(root, 'tests/hex_encode-brickwright/check.py'),
    base64_encodeJs: path.join(root, 'tests/base64_encode-brickwright/check.js'),
    base64_encodePy: path.join(root, 'tests/base64_encode-brickwright/check.py'),
    base64Js: path.join(root, 'tests/base64-brickwright/check.js'),
    base64Py: path.join(root, 'tests/base64-brickwright/check.py'),
    q8Js: path.join(root, 'tests/q8-brickwright/check.js'),
    q8Py: path.join(root, 'tests/q8-brickwright/check.py'),
    iniJs: path.join(root, 'tests/ini-brickwright/check.js'),
    iniPy: path.join(root, 'tests/ini-brickwright/check.py'),
    jsonJs: path.join(root, 'tests/json-brickwright/check.js'),
    jsonPy: path.join(root, 'tests/json-brickwright/check.py'),
    hexJs: path.join(root, 'tests/hex-brickwright/check.js'),
    hexPy: path.join(root, 'tests/hex-brickwright/check.py')
})) fixtures[name] = await fs.readFile(file, 'utf8');
const bcdFile = await fs.readFile(path.join(root, 'tests/vectors/bcd_decode.tsv'), 'utf8');
const bcdVectors = bcdFile.trimEnd().split('\n').slice(1).map(line => line.split('\t').map(Number));
fixtures.bcd_decodeJs = 'const vectors = ' + JSON.stringify(bcdVectors) + ';\n' + fixtures.bcd_decodeJs;
fixtures.bcd_decodePy = 'vectors = ' + JSON.stringify(bcdVectors) + '\n' + fixtures.bcd_decodePy;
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
const crc8File = await fs.readFile(path.join(root, 'tests/vectors/crc8.tsv'), 'utf8');
const crc8Vectors = crc8File.trimEnd().split('\n').slice(1).map(line => line.split('\t').map(Number));
fixtures.crc8Js = 'const vectors = ' + JSON.stringify(crc8Vectors) + ';\n' + fixtures.crc8Js;
fixtures.crc8Py = 'vectors = ' + JSON.stringify(crc8Vectors) + '\n' + fixtures.crc8Py;
const calendarFile = await fs.readFile(path.join(root, 'tests/vectors/calendar.tsv'), 'utf8');
const calendarVectors = calendarFile.trimEnd().split('\n').slice(1).map(line => line.split('\t').map(Number));
const dateFile = await fs.readFile(path.join(root, 'tests/vectors/date-valid.tsv'), 'utf8');
const dateVectors = dateFile.trimEnd().split('\n').slice(1).map(line => line.split('\t').map(Number));
fixtures.calendarJs = `const calendarVectors = ${JSON.stringify(calendarVectors)};\nconst dateVectors = ${JSON.stringify(dateVectors)};\n` + fixtures.calendarJs;
fixtures.calendarPy = `calendar_vectors = ${JSON.stringify(calendarVectors)}\ndate_vectors = ${JSON.stringify(dateVectors)}\n` + fixtures.calendarPy;
const ceildivFile = await fs.readFile(path.join(root, 'tests/vectors/ceildiv.tsv'), 'utf8');
const ceildivVectors = ceildivFile.trimEnd().split('\n').slice(1).map(line => line.split('\t').map(Number));
fixtures.ceildivJs = 'const vectors = ' + JSON.stringify(ceildivVectors) + ';\n' + fixtures.ceildivJs;
fixtures.ceildivPy = 'vectors = ' + JSON.stringify(ceildivVectors) + '\n' + fixtures.ceildivPy;
const isqrtFile = await fs.readFile(path.join(root, 'tests/vectors/isqrt.tsv'), 'utf8');
const isqrtVectors = isqrtFile.trimEnd().split('\n').slice(1).map(line => line.split('\t').map(Number));
fixtures.isqrtJs = 'const vectors = ' + JSON.stringify(isqrtVectors) + ';\n' + fixtures.isqrtJs;
fixtures.isqrtPy = 'vectors = ' + JSON.stringify(isqrtVectors) + '\n' + fixtures.isqrtPy;
const gcdFile = await fs.readFile(path.join(root, 'tests/vectors/gcd.tsv'), 'utf8');
const gcdVectors = gcdFile.trimEnd().split('\n').slice(1).map(line => line.split('\t').slice(1).map(Number));
fixtures.gcdJs = 'const vectors = ' + JSON.stringify(gcdVectors) + ';\n' + fixtures.gcdJs;
fixtures.gcdPy = 'vectors = ' + JSON.stringify(gcdVectors) + '\n' + fixtures.gcdPy;
const popcountFile = await fs.readFile(path.join(root, 'tests/vectors/popcount16.tsv'), 'utf8');
const popcountVectors = popcountFile.trimEnd().split('\n').slice(1).map(line => line.split('\t').map(Number));
fixtures.popcount16Js = 'const vectors = ' + JSON.stringify(popcountVectors) + ';\n' + fixtures.popcount16Js;
fixtures.popcount16Py = 'vectors = ' + JSON.stringify(popcountVectors) + '\n' + fixtures.popcount16Py;
const q8File = await fs.readFile(path.join(root, 'tests/vectors/q8.tsv'), 'utf8');
const q8Vectors = q8File.trimEnd().split('\n').slice(1).map(line => line.split('\t').map(Number));
fixtures.q8Js = 'const q8Vectors = ' + JSON.stringify(q8Vectors) + ';\n' + fixtures.q8Js;
fixtures.q8Py = 'q8_vectors = ' + JSON.stringify(q8Vectors) + '\n' + fixtures.q8Py;
for (const decoder of ['hex', 'base64']) {
    const text = await fs.readFile(path.join(root, 'tests/vectors', decoder + '.tsv'), 'utf8');
    const rows = text.split('\n').slice(1).filter(Boolean).map(line => {
        const [name, input, capacity, status, output] = line.split('\t');
        return [name, Buffer.from(input, 'hex').toString('latin1'), Number(capacity), Number(status),
            [...Buffer.from(output, 'hex')]];
    });
    // JSON escapes embedded NUL and newline in the source for both languages.
    fixtures[decoder + 'Js'] = 'const ' + decoder + 'Vectors = ' + JSON.stringify(rows) + ';\n' + fixtures[decoder + 'Js'];
    fixtures[decoder + 'Py'] = decoder + '_vectors = ' + JSON.stringify(rows) + '\n' + fixtures[decoder + 'Py'];
}
// The worker encoder allocates its result. Capacity failures belong to the caller-buffer ABI.
for (const encoder of ['base64_encode', 'hex_encode']) {
    const file = await fs.readFile(path.join(root, 'tests/vectors', encoder + '.tsv'), 'utf8');
    const cases = file.split('\n').slice(1).filter(Boolean).map(line => line.split('\t'))
        .filter(([, , , status]) => Number(status) === 0)
        .map(([name, input, , , output]) => [name, [...Buffer.from(input, 'hex')], Buffer.from(output, 'hex').toString('ascii')]);
    fixtures[encoder + 'Js'] = 'const vectors = ' + JSON.stringify(cases) + ';\n' + fixtures[encoder + 'Js'];
    fixtures[encoder + 'Py'] = 'vectors = ' + JSON.stringify(cases) + '\n' + fixtures[encoder + 'Py'];
}
const jsonFile = await fs.readFile(path.join(root, 'tests/vectors/json.tsv'), 'utf8');
const jsonVectors = jsonFile.trimEnd().split('\n').slice(1).map(line => {
    const [name, source, capacity, result] = line.split('\t');
    return [name, Buffer.from(source, 'hex').toString('latin1'), Number(capacity), Number(result)];
});
fixtures.jsonJs = 'const jsonVectors = ' + JSON.stringify(jsonVectors) + ';\n' + fixtures.jsonJs;
fixtures.jsonPy = 'json_vectors = ' + JSON.stringify(jsonVectors) + '\n' + fixtures.jsonPy;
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
        // Skulpt 1.2.0 can lose a pending return if a time slice expires during
        // a nested Python import. Check the shipped resolver path independent of timing.
        const checkedImport = python + `
            let resolvingCrispLib = false;
            Sk.onBeforeImport = function (name) {
                if (name === 'crisplib') resolvingCrispLib = true;
                if (name === '_crisplib' && resolvingCrispLib) {
                    throw new Error('crisplib attempted a nested private import');
                }
            };
            Sk.onAfterImport = function (name) {
                if (name === 'crisplib') resolvingCrispLib = false;
            };
        `;
        const results = [];
        for (const [name, source] of [
            ['javascript', javascript], ['python', checkedImport], ['searchJs', javascript], ['searchPy', python],
            ['sortJs', javascript], ['sortPy', python], ['prngJs', javascript], ['prngPy', python],
            ['hexJs', javascript], ['hexPy', python], ['jsonJs', javascript], ['jsonPy', python],
            ['iniJs', javascript], ['iniPy', python], ['q8Js', javascript], ['q8Py', python],
            ['bcd_decodeJs', javascript], ['bcd_decodePy', python],
            ['hex_encodeJs', javascript], ['hex_encodePy', python],
            ['popcount16Js', javascript], ['popcount16Py', python],
            ['base64Js', javascript], ['base64Py', python],
            ['base64_encodeJs', javascript], ['base64_encodePy', python],
            ['crc8Js', javascript], ['crc8Py', python],
            ['calendarJs', javascript], ['calendarPy', python],
            ['ceildivJs', javascript], ['ceildivPy', python],
            ['isqrtJs', javascript], ['isqrtPy', python],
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
        const module = name.replace(/(?:Js|Py)$/, '');
        const expected = module === name ? '65535 10673 51700\n51700 51074\n' : module + ' OK\n';
        assert.equal(result.output, expected, name);
    }
    if (process.env.CRISPLIB_EVIDENCE) {
        for (const [language, fixture] of [['javascript', 'check.js'], ['python', 'check.py']]) {
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.bcd_decode',
                'brickwright-' + language, 'c/core/bcd_decode.c', 'tests/bcd_decode-brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.crc8',
                'brickwright-' + language, 'c/core/crc8.c', 'tests/crc8-brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.calendar',
                'brickwright-' + language, 'c/core/calendar.c', 'tests/calendar-brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.ceildiv',
                'brickwright-' + language, 'c/core/ceildiv.c', 'tests/ceildiv-brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.isqrt',
                'brickwright-' + language, 'c/core/isqrt.c', 'tests/isqrt-brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.gcd',
                'brickwright-' + language, 'c/core/gcd.c', 'tests/gcd-brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.hex_encode',
                'brickwright-' + language, 'c/core/hex_encode.c', 'tests/hex_encode-brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.base64_encode',
                'brickwright-' + language, 'c/core/base64_encode.c', 'tests/base64_encode-brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.base64',
                'brickwright-' + language, 'c/core/base64.c', 'tests/base64-brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.popcount16',
                'brickwright-' + language, 'c/core/popcount16.c', 'tests/popcount16-brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.q8',
                'brickwright-' + language, 'c/core/q8.c', 'tests/q8-brickwright/' + fixture,
                fileURLToPath(import.meta.url)]);
            execFileSync('python3', [path.join(root, 'tools/catalog_evidence.py'), 'crisp.ini',
                'brickwright-' + language, 'c/core/ini.c', 'tests/ini-brickwright/' + fixture,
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
    console.log('Brickwright offline JavaScript and Skulpt passed all module fixtures in ' +
        results.length + ' fresh workers; Chromium ' + browser.version());
} finally {
    await browser.close();
}
