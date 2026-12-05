# Brickwright console workers

The JavaScript and Python workers use the same freestanding C89 providers for CRC-16 and signed search. Both Wasm modules ship inside one ES module. The first call to each algorithm creates its own instance in the worker. Subsequent calls reuse that instance until the Code-tab session ends.

```js
const prefix = crispLib.crc16([0]);
console.log(crispLib.crc16([128, 255], prefix)); // 51700
const hit = crispLib.lowerBoundI16([-9, -2, -2, 7], -2);
console.log(hit.position, hit.found); // 1 true
```

```python
from crisplib import crc16, crc16_byte, lower_bound_i16
print(crc16([128, 255], crc16([0])))  # 51700
print(lower_bound_i16([-9, -2, -2, 7], 3))  # (3, False)
```

For a checksum over a whole sequence the optional second argument supplies
the starting state (default 65535). The byte primitives take state first.
Invalid scalar inputs raise errors at the language boundary, including
out-of-range integers, booleans and fractional values.

## Build and replay

Generate the worker module with Clang and a wasm32-capable LLD. The
qualified downstream snapshot uses the LLVM installation in Emscripten
4.0.23. CRC uses a 274-byte import-free module with zero initial memory
pages. [Signed search](search.md#browser-memory-and-cost) uses a separate
394-byte import-free module. They are lazily instantiated independently.
The generated ES module including both bindings and the MIT notice is
7,705 bytes. Its SHA-256 for this toolchain is
`7d9bfeffc579cb94975df8fa1d0f9be72d054bc7380e53a4d352ba50b81465bf`.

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
[Code-tab integration](https://github.com/CrispStrobe/brickwright/pull/2289)
to check the installed module byte-for-byte and exercise the downstream
builders directly.

For catalog execution evidence, start a fresh file and export its path in
`CRISPLIB_EVIDENCE`. Set `WASM_CC` to the same Wasm compiler used to build
the supplied module, or pass it as `--cc` to the replay. In evidence mode
the test rebuilds the module in a temporary directory and requires byte
equality before executing any workers. It records each language only after
the worker output and argument checks pass.

Both paths passed in Chromium 151.0.7922.34 with Skulpt 1.2.0. Browser
network access was disabled before launching the workers. Two new workers per module and language checked CRC streaming and error cases, signed search vectors, invalid arguments and the maximum 32,767-element worker input. The tests use the production execution
session and worker builders. Interactive IDE package selection, source
stepping and physical board execution remain open in CLIB14 and CLIB08.
