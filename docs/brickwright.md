# Brickwright console workers

The JavaScript and Python workers can use the same freestanding Wasm export
compiled from CrispLib's C89 source. The module is embedded in an ES module
at build time. The first byte update instantiates it in the worker. Subsequent
updates reuse that instance, and each new Code-tab session starts fresh.

```js
const prefix = crispLib.crc16([0]);
console.log(crispLib.crc16([128, 255], prefix)); // 51700
```

```python
from crisplib import crc16, crc16_byte
print(crc16([128, 255], crc16([0])))  # 51700
```

For a checksum over a whole sequence the optional second argument supplies
the starting state (default 65535). The byte primitives take state first.
Invalid scalar inputs raise errors at the language boundary, including
out-of-range integers, booleans and fractional values.

## Build and replay

Generate the worker module with Clang and a wasm32-capable LLD. The
qualified downstream snapshot uses the LLVM installation in Emscripten
4.0.23. The verified Wasm binary is 274 bytes and has zero imports. It exports the
byte-update function and a memory with zero initial pages. The complete
generated ES module, including both language adapters and the MIT notice,
is 4,340 bytes. Its SHA-256 for the pinned toolchain is
`13d45e21b7cba9ee1b0cf3333799ed119aa5cb297ac6510745bc3545884ded2f`.

```sh
python3 tools/build-worker-sdk.py --cc "$WASM_CC" /tmp/crisplib-worker.mjs
npm ci --prefix tests/brickwright --ignore-scripts
node tests/brickwright/node_modules/playwright-core/cli.js install chromium --only-shell
node tools/test-brickwright.mjs --brickwright "$BRICKWRIGHT" \
  --skulpt tests/brickwright/node_modules/skulpt/dist --sdk /tmp/crisplib-worker.mjs \
  --playwright tests/brickwright/node_modules/playwright-core/index.mjs
```

With Brickwright revision `639315ee34f8ea3d818cbcced64212614311d4b4`,
the fixture supplies the generated module to the production session and
worker builders. Pass `--integrated` with a checkout containing the
[Code-tab integration](https://github.com/CrispStrobe/brickwright/pull/2288)
to check the installed module byte-for-byte and exercise the downstream
builders directly.

For catalog execution evidence, start a fresh file and export its path in
`CRISPLIB_EVIDENCE`. Set `WASM_CC` to the same Wasm compiler used to build
the supplied module, or pass it as `--cc` to the replay. In evidence mode
the test rebuilds the module in a temporary directory and requires byte
equality before executing any workers. It records each language only after
the worker output and argument checks pass.

Both paths passed in Chromium 151.0.7922.34 with Skulpt 1.2.0. Browser
network access was disabled before launching the workers. Two new workers
per language checked the standard input, a binary sequence with a NUL,
streaming and rejected arguments. The tests use the production execution
session and worker builders. Interactive IDE package selection, source
stepping and physical board execution remain open in CLIB14 and CLIB08.
