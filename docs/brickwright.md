# Brickwright console workers

The JavaScript and Python workers use the same freestanding C89 providers for CRC-16, signed search and bounded sorting. The three Wasm modules ship inside one ES module. The first call to each algorithm creates its own instance in the worker. Subsequent calls reuse that instance until the Code-tab session ends.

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

## Sorting in place

Both workers call the C89 sort with a private linear-memory copy and
write its sorted range back to the same container. The indices satisfy
`0 <= first <= limit <= length <= 32767`. Sorting an empty range or a
singleton succeeds. Each slot must contain an integer from −32768 to 32767.

```js
const values = new Int16Array([90, 4, -2, 4, 1, -90]);
crispLib.sortI16(values, 1, 5); // values now holds [90, -2, 1, 4, 4, -90]
```

```python
from crisplib import sort_i16
values = [90, 4, -2, 4, 1, -90]
sort_i16(values, 1, 5)  # values now holds [90, -2, 1, 4, 4, -90]
```

JavaScript accepts ordinary dense arrays with data elements and
`Int16Array` views. Sparse arrays and accessor properties raise
`TypeError`. The slots in a range of at least two elements must be
writable. Python accepts mutable lists. Bounds and all elements are
validated before mutation. The bindings return JavaScript `undefined`
and Python `None`. Both scan and copy the input in O(length) time.
Their temporary buffers are separate from the core's constant workspace.

## Build and replay

Generate the worker module with Clang and a wasm32-capable LLD. The
qualified downstream snapshot uses the LLVM installation in Emscripten
4.0.23. CRC uses a 274-byte import-free module with zero initial memory
pages. [Signed search](search.md#browser-memory-and-cost) uses a separate
394-byte import-free module. The sort Wasm is 617 bytes with no imports,
one initial 64 KiB page and a two-page maximum. Sorting 32,767 integers
uses both pages. The generated ES module including all bindings and the
MIT notice is 11,958 bytes. Its SHA-256 for this toolchain is
`3968a7708cc761e5d6136fc28b3047f059090b4eae9828b09e9d07f7cc3436bb`.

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
[Code-tab integration](https://github.com/CrispStrobe/brickwright/pull/2295)
to check the installed module byte-for-byte and exercise the downstream
builders directly.

For catalog execution evidence, start a fresh file and export its path in
`CRISPLIB_EVIDENCE`. Set `WASM_CC` to the same Wasm compiler used to build
the supplied module, or pass it as `--cc` to the replay. In evidence mode
the test rebuilds the module in a temporary directory and requires byte
equality before executing any workers. It records each language only after
the worker output and argument checks pass.

Both paths passed in Chromium 151.0.7922.34 with Skulpt 1.2.0. Browser
network access was disabled before launching the workers. Each of the three modules ran twice per language in a fresh worker.
The sort checks cover the common vectors, input aliases, untouched
sentinels, rejected inputs and a reverse-ordered 32,767-element sequence.
CRC and search replay their existing fixtures in the same production
session and worker builders. Interactive IDE package selection, source
stepping and physical board execution remain open in CLIB14 and CLIB08.
