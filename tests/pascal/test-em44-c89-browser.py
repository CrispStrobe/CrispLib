#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Compare an extracted CrispLib C89 SDK with native ACK and a disconnected Chromium worker."""
import argparse
import base64
import hashlib
import json
import os
import subprocess
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

from playwright.sync_api import sync_playwright


def digest(data):
    return hashlib.sha256(data).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


class Handler(SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def end_headers(self):
        self.send_header('Cache-Control', 'no-store')
        super().end_headers()


REPLAY = """async ({request, files, cases}) => {
    const baseURL = new URL('./', location.href);
    const {createCompiler, getCompilerCapabilities} = await import('./ack.mjs');
    const {createEmRunner} = await import('./em.mjs');
    const caps = await getCompilerCapabilities({baseURL});
    if (caps.targetDetails.em44?.pascalCProviderVersion !== 1) throw Error('EM44 needs Pascal C provider v1');
    const compiler = createCompiler({baseURL}), runner = createEmRunner({baseURL});
    const runs = [], refusals = [];
    async function compile(source) {
        const result = await compiler.compile({...request, files: {...files, 'checksum.p': source}});
        const run = await runner.run({artifact: result.artifact});
        runs.push({image: btoa(String.fromCharCode(...new Uint8Array(result.artifact))),
            stdout: new TextDecoder().decode(run.stdout), stderr: new TextDecoder().decode(run.stderr),
            exitCode: run.exitCode, model: run.model, runner: run.runner, provider: result.pascalProvider});
    }
    async function refuse(name, options, expected) {
        try { await compiler.compile(options); }
        catch (err) {
            if (err.code !== 'INVALID_REQUEST' || !expected.test(err.message)) throw err;
            refusals.push({name, code: err.code, message: err.message});
            return;
        }
        throw Error('Unexpectedly accepted ' + name);
    }
    try {
        await compile(cases[0]);
        await refuse('wrong model', {...request, files, pascalProvider: {...request.pascalProvider, model:'em22'}}, /EM44/);
        const incomplete = {...files};
        delete incomplete[request.pascalProvider.sources[0]];
        await refuse('missing provider source', {...request, files: incomplete}, /supplied .c files/);
        await compile(cases[1]);
        await compile(cases[0]);
        return {runs, refusals};
    } finally { compiler.dispose(); runner.dispose(); }
}"""


def browser_replay(package, executable, inputs):
    with sync_playwright() as playwright, playwright.chromium.launch(executable_path=executable) as browser:
        context = browser.new_context()
        with ThreadingHTTPServer(('127.0.0.1', 0), partial(Handler, directory=package)) as server:
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            url = f'http://127.0.0.1:{server.server_port}/index.html'
            try:
                page = context.new_page()
                page.goto(url)
                require(not page.evaluate('caches.keys()'), 'expected empty installation cache')
                state = page.evaluate("""async () => {
                    const {installOfflineCompiler} = await import('./offline.mjs');
                    return (await installOfflineCompiler()).state;
                }""")
                require(state == 'ready', 'ACK offline package did not install')
                page.close()
            finally:
                server.shutdown()
                thread.join()
        context.set_offline(True)
        page = context.new_page()
        page.goto(url)
        require(page.evaluate('!!navigator.serviceWorker.controller'), 'offline package has no service worker')
        result = page.evaluate(REPLAY, inputs)
        return {'version': browser.version, 'offlineWithOriginClosed': True, **result}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('sdk', type=Path, help='extracted CrispLib C89 SDK')
    parser.add_argument('compiler', type=Path, help='installed ACK browser package with EM44 Pascal C provider v1')
    parser.add_argument('--ack', required=True, type=Path, help='matching native ACK SDK root')
    parser.add_argument('--executable', help='use an installed Chromium executable')
    parser.add_argument('--receipt', type=Path, help='write the JSON receipt here (default: stdout)')
    args = parser.parse_args()
    sdk = args.sdk.resolve()
    def member_bytes(name):
        path = (sdk / name).resolve()
        require(path.is_relative_to(sdk), f'Invalid SDK member {name}')
        return path.read_bytes()

    route_path = 'abi/pascal/crc16-em44-c89.json'
    manifest = member_bytes(route_path)
    require(manifest == (Path(__file__).resolve().parents[2] / route_path).read_bytes(), 'Unexpected SDK manifest')
    route = json.loads(manifest)
    request = route['compilerRequest']
    files = {}
    for name, member in route['compilerFiles'].items():
        raw = member_bytes(member)
        expected = route['sourceSha256'] if member == 'checksum.p' else route['inputs'][member]
        require(digest(raw) == expected, f'SDK digest mismatch for {member}')
        files[name] = raw.decode('utf-8')
    original = files['checksum.p']
    require(original.count('123456789') == 1, 'canonical example differs')
    cases = [original, original.replace('123456789', '123456788')]
    result = browser_replay(args.compiler.resolve(), args.executable, {'request': request, 'files': files, 'cases': cases})

    package_files = {entry['path']: entry['sha256'] for entry in
                     json.loads((args.compiler / 'manifest.json').read_bytes())['files']}
    expected_runner = {'moduleSha256': package_files['stage-em-int.mjs'],
                       'wasmSha256': package_files['stage-em-int.wasm']}
    native = args.ack.resolve()
    driver, interpreter = native / 'bin/ack', native / 'lib/ack/em_int'
    with TemporaryDirectory(prefix='crisplib-c89-browser-') as temp:
        root = Path(temp)
        for name, source in files.items():
            target = (root / name).resolve()
            require(target.is_relative_to(root), 'invalid compiler input path')
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(source.encode())
        options = dict(cwd=root, env={**os.environ, 'ACKDIR': str(native)}, timeout=30,
                       check=True, capture_output=True)
        native_args = ['-mem44', '-O1', '-.p', '-Iprovider/include', 'checksum.p',
                       *request['pascalProvider']['sources'], '-o', 'checksum.out']
        for row, name, source, expected in zip(result['runs'], ['original', 'edited', 'recovered'],
                                                [*cases, cases[0]], ['10673\n', '14736\n', '10673\n'], strict=True):
            (root / 'checksum.p').write_bytes(source.encode())
            subprocess.run([driver, *native_args], **options)
            image = (root / 'checksum.out').read_bytes()
            run = subprocess.run([interpreter, 'checksum.out'], **options)
            require(row.pop('provider') == request['pascalProvider'], f'{name} provider selection changed')
            require(row['runner'] == expected_runner, f'{name} EM runner differs from the installed manifest')
            require(base64.b64decode(row.pop('image'), validate=True) == image, f'{name} image differs from native')
            require((row['stdout'], row['stderr'], row['exitCode'], row['model']) == (expected, '', 0, 'em44')
                    and (run.stdout.decode(), run.stderr) == (expected, b''), f'{name} execution mismatch')
            row.update(name=name, bytes=len(image), imageSha256=digest(image), sourceSha256=digest(source.encode()))
    receipt = {'schemaVersion': 1, 'sdkManifestSha256': digest(manifest), 'compilerRequest': request,
               'compilerPackageSha256': {name: digest((args.compiler / name).read_bytes())
                                         for name in ['manifest.json', 'ack.mjs', 'runtime.mjs']},
               'nativeDriverSha256': digest(driver.read_bytes()), 'nativeInterpreterSha256': digest(interpreter.read_bytes()),
               'nativeArgs': native_args, 'chromium': result}
    encoded = json.dumps(receipt, indent=2) + '\n'
    if args.receipt:
        args.receipt.write_text(encoded, encoding='utf-8')
    else:
        print(encoded, end='')


if __name__ == '__main__':
    main()
