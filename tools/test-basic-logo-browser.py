#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Build a C-backed Logo browser runtime and run both interpreters in Chromium."""
import argparse
import functools
import hashlib
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
import runpy
import shutil
import tempfile
import threading
from pathlib import Path

from playwright.sync_api import sync_playwright

shared = runpy.run_path(str(Path(__file__).with_name("test-basic-logo.py")))
SDK, run = shared["SDK"], shared["run"]


def stage_logo(checkout, web, emcc, work):
    run(["git", "apply", SDK / "bindings/logo/browser.patch"], checkout)
    inputs = {
        "interpreter.c": "bindings/logo/interpreter.c",
        "parts.h": "bindings/logo/parts.h",
        "crc16.c": "c/core/crc16.c",
        "include/crisp/crc16.h": "include/crisp/crc16.h",
        "include/crisp/types.h": "include/crisp/types.h",
    }
    staged = checkout / "core/crisplib"
    for name, supplier in inputs.items():
        target = staged / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(SDK / supplier, target)
    shutil.copytree(checkout / "web", web)
    run(["python3", "scripts/build_wasm.py", "--with-crisplib-crc16", "--emcc", emcc,
         "--work-dir", work / "link", "--output", web / "runtime"], checkout)
    receipt = json.loads((web / "runtime/build.json").read_text())
    digests = {item["path"]: item["sha256"] for item in receipt["inputs"]}
    for name, supplier in inputs.items():
        expected = hashlib.sha256((SDK / supplier).read_bytes()).hexdigest()
        if digests.get(f"core/crisplib/{name}") != expected:
            raise RuntimeError(f"missing or incorrect supplier input in Logo receipt: {supplier}")


def run_workers(public, programs, executable):
    class QuietHandler(SimpleHTTPRequestHandler):
        def log_message(self, *_):
            pass

    (public / "index.html").write_text("<!doctype html><title>CRC replay</title>")
    handler = functools.partial(QuietHandler, directory=str(public))
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with sync_playwright() as pw:
                browser = pw.chromium.launch(executable_path=executable)
                page = browser.new_page()
                page.goto(f"http://127.0.0.1:{server.server_port}")
                for language, source, expected, error_case in programs:
                    result = page.evaluate("""async ({language, source, errorCase}) => {
                        if (language === 'basic') {
                            const {createWasmSession} = await import('/basic/src/wasm-session.mjs');
                            const host = createWasmSession({timeoutMs: 30000});
                            try {
                                const {status, text, error} = await host.run(source);
                                if (status !== 'completed') throw new Error(JSON.stringify({status, error}));
                                return text;
                            } finally { await host.dispose(); }
                        }
                        const {LogoBrowserSession} = await import('/logo/session.mjs');
                        const messages = [];
                        const host = new LogoBrowserSession({onEvent: e => messages.push(e)});
                        try {
                            const result = await host.run(source);
                            if (errorCase) {
                                const diagnostic = messages.filter(e => e.kind === 'stderr').map(e => e.text).join('');
                                if (result.status !== 'error' || !diagnostic.includes("doesn't like bad as input"))
                                    throw new Error(JSON.stringify({result, messages}));
                            } else if (result.status !== 'ok') throw new Error(JSON.stringify({result, messages}));
                            return messages.filter(e => e.kind === 'stdout').map(e => e.text).join('');
                        } finally { host.dispose(); }
                    }""", {"language": language, "source": source, "errorCase": error_case})
                    if result.splitlines() != [str(value) for value in expected]:
                        raise RuntimeError(f"unexpected {language} worker output: {result!r}")
                    print(f"PASS {language} interpreted Chromium {browser.version}", flush=True)
                browser.close()
        finally:
            server.shutdown()
            thread.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("basic", "logo", "basic-wasm", "emcc"):
        parser.add_argument("--" + name, required=True, type=lambda s: Path(s).resolve())
    parser.add_argument("--chromium", help="Chromium executable (default is Playwright's installed browser)")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="crisplib-browser-") as temporary:
        work = Path(temporary)
        public = work / "public"
        basic = shared["checkout"]("basic", args.basic, work)
        logo = shared["checkout"]("logo", args.logo, work)
        shutil.copytree(basic / "src", public / "basic/src")
        wasm = public / "basic/.build/wasm"
        wasm.mkdir(parents=True)
        for name in ("crispbasic.mjs", "crispbasic.wasm"):
            shutil.copyfile(args.basic_wasm / name, wasm / name)
        stage_logo(logo, public / "logo", args.emcc, work)
        programs = []
        for language in ("basic", "logo"):
            fixture, expected = shared["corpus"](language, work)
            source = fixture.read_text()
            if language == "basic":
                source += (SDK / "bindings/basic/standalone.bas").read_text()
            programs.append((language, source, expected, False))
        basic_errors = ((SDK / "tests/basic/type-errors.bas").read_text() +
                        (SDK / "bindings/basic/standalone.bas").read_text())
        programs.append(("basic", basic_errors, [6, 6, -1, -1], False))
        programs.append(("logo", (SDK / "tests/logo/type-error.lgo").read_text(), [], True))
        run_workers(public, programs, args.chromium)


if __name__ == "__main__":
    main()
