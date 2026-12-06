# Brickwright console workers

The JavaScript and Python workers use the same freestanding C89 providers for CRC-8/SMBUS, CRC-16, signed search, bounded sorting, deterministic pseudorandom sequences, hexadecimal decoding and encoding, bounded JSON tokenization, INI lookup, saturating Q8.8 multiplication, strict Base64 decoding and encoding, Gregorian month lengths and date validation, greatest common divisors, 16-bit population counts and [integer square roots](isqrt.md). Each provider is its own Wasm module, and all of them ship inside one ES module. The first call to each algorithm creates its own instance in the worker. Subsequent calls reuse that instance until the Code-tab session ends.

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
For CRC-16 and search, invalid scalar inputs raise errors at the language boundary, including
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

## Repeatable pseudorandom sequences

Choose an integer seed from 1 to 30,268. Pass the previous output into
each successive call. Both workers use the C89 first Wichmann–Hill
component. Each sequence keeps its state in an ordinary program variable.

```js
let state = crispLib.prngNext(1); // 171
state = crispLib.prngNext(state); // 29241
```

```python
from crisplib import prng_next
state = prng_next(1)  # 171
state = prng_next(state)  # 29241
```

Integers outside the seed range return zero, including large Python
integers and JavaScript numbers whose low 32 bits would form a valid
seed. JavaScript requires integer `Number` values. Python accepts
`int` and rejects booleans. Invalid types raise `TypeError`. See the
[sequence definition and period](prng.md).

## Decode hexadecimal text into an existing buffer

Each pair of ASCII digits represents one byte. Both upper- and lowercase
A–F are accepted. Supply a string of up to 65,534 characters and a
destination with space for half as many bytes. The return value counts the
bytes written. Empty input returns zero. The suffix of the destination
keeps its previous contents.

```js
const out = new Uint8Array([7, 7, 7, 7]);
const written = crispLib.hexDecodeInto("00ff80", out);
// written === 3, out contains [0, 255, 128, 7]
```

```python
from crisplib import hex_decode_into
out = [7, 7, 7, 7]
written = hex_decode_into("00ff80", out)
# written == 3, out == [0, 255, 128, 7]
```

Input must contain an even number of hexadecimal digits. A prefix,
whitespace, or any other character raises JavaScript `SyntaxError`.
A short output buffer or an input beyond the worker limit raises
`RangeError`. Python raises `ValueError` for each of these cases.
Both workers raise `TypeError` for incompatible container types and
preserve the caller's output on failure.

The Wasm binding validates and decodes in place in private linear memory before copying the decoded prefix into caller storage. The source and destination have different language types. Python uses a temporary byte array and writes ordinary Python integers to the destination list.

## Greatest common divisor

Use `crispLib.gcd(a, b)` in JavaScript or import `gcd` in Python. Both
operands range from 0 to 32,767. A zero operand returns the other operand,
and two zeros return zero. An integer outside the range returns −1.
Booleans, strings and fractional operands raise a type error.

```js
console.log(crispLib.gcd(84, 30)); // 6
```

```python
from crisplib import gcd
print(gcd(0, 32767))  # 32767
```

## Count tokens and read their source spans

`crispLib.jsonTokens(text, capacity)` and `crisplib.json_tokens(text, capacity)`
count tokens in a string of up to 127 ASCII characters. Supply from zero to
12 token slots. An object, array, key, string or primitive uses one slot.
Empty input yields zero. The tokenizer follows the upstream jsmn strict-mode
rules. For example, it accepts multiple roots and a trailing array comma,
and a top-level number needs a trailing delimiter. Use a JSON validator
when the application needs full JSON grammar checking.

Use `jsonTokenField(text, index, field)` in JavaScript or
`json_token_field(text, index, field)` in Python to inspect a token.
Each call parses with 12 slots. Tokens start at index zero in source order.
Field 0 gives the kind (object 1, array 2, string 3, primitive 4), fields
1 and 2 give the start and exclusive end offsets, and field 3 gives the
direct child count. A string span excludes its quotes and retains escapes.

```js
const text = '{"names":["Ada"]}';
const count = crispLib.jsonTokens(text, 4); // 4
const start = crispLib.jsonTokenField(text, 3, 1);
const end = crispLib.jsonTokenField(text, 3, 2);
console.log(text.slice(start, end)); // Ada
```

```python
from crisplib import json_tokens, json_token_field
text = '{"names":["Ada"]}'
assert json_tokens(text, 4) == 4
start = json_token_field(text, 3, 1)
end = json_token_field(text, 3, 2)
print(text[start:end])  # Ada
```

Both APIs return −1 for invalid syntax or an unsupported character,
−2 for incomplete input, −3 when the token slots fill, and −4 for a
length, capacity, token index or field outside the profile. Incorrect
argument types raise `TypeError`. Input may contain printable ASCII,
tab, carriage return and line feed.

## Look up an INI setting

```js
const doc = "[ui]\ncolor=blue\n";
console.log(crispLib.iniLookup(doc, "ui", "color", 4)); // blue
```

```python
from crisplib import ini_lookup
assert ini_lookup("[ui]\ncolor=blue", "ui", "color", 3) == -3
```

The optional fourth argument limits the value length and defaults to 127 bytes. The result is a string on success, including an empty string for a present empty value. Errors return numeric status codes. A missing key yields −2 and a malformed document yields −1. The provider reads through the end of the document before exposing a match. The [INI API guide](ini.md) specifies framing, syntax and all four error codes.

The Skulpt worker registers `crisplib` as a public builtin. This lets an ordinary `from crisplib import ini_lookup` complete in a single module load. The former two-step import could lose its result when Skulpt yielded between the public wrapper and its private builtin. The private module remains available. The public CRC function accepts Python iterables, including generators, and preserves the optional `state` keyword.

## Multiply signed Q8.8 values

Pass two integers from −32768 to 32767. They represent fixed-point values in units of 1/256. For example, 384 represents 1.5 and −128 represents −0.5. The result uses the same scale. Products round to the nearest raw integer with halfway cases rounded away from zero. Overflow returns 32767 or −32768 according to the sign of the product.

```js
console.log(crispLib.q8MulSat(384, -128)); // -192 represents -0.75
console.log(crispLib.q8MulSat(-1, 128));   // -1 after rounding a negative half step
```

```python
from crisplib import q8_mul_sat
assert q8_mul_sat(384, -128) == -192
assert q8_mul_sat(-32768, -256) == 32767
```

JavaScript checks both operands before Wasm integer conversion. Values outside the signed 16-bit range raise `RangeError`, and noninteger inputs raise `TypeError`. Python requires `int`, rejects booleans and floats with `TypeError`, and raises `ValueError` for out-of-range integers.

## Decode a Base64 payload

Each worker accepts the standard Base64 alphabet, with `=` padding for a final one- or two-byte group. The unused bits in the last digit must be zero. For example, `Zg==` decodes to the single byte 102. The decoder rejects `Zh==`, embedded whitespace, missing or extra padding, and the URL-safe characters `-` and `_`.

```js
const payload = new Uint8Array(3);
const n = crispLib.base64DecodeInto("AID/", payload); // 3 bytes: 0, 128, 255
console.log(crispLib.crc16(payload.subarray(0, n)));  // 51700
```

```python
from crisplib import base64_decode_into, crc16
payload = [0] * 3
n = base64_decode_into("AID/", payload)
print(crc16(payload[:n]))  # 51700
```

The limit is 65,532 input characters and 49,149 decoded bytes. Empty input returns zero. The function writes only the decoded prefix. Malformed input raises JavaScript `SyntaxError`. Exceeding the input limit or passing a short destination raises `RangeError`. Python reports these cases with `ValueError`. Incompatible argument types raise `TypeError` in both languages. On failure the caller's entire destination retains its original contents.

## Calculate CRC-8/SMBUS

Start with state zero. Pass each byte and the previous result to the byte
step, with the state as the first argument. The result for the ASCII bytes
of `123456789` is 244 (0xF4). Feeding that byte into the same state gives
the zero residue.

```js
const packet = new Uint8Array([49, 50, 51, 52, 53, 54, 55, 56, 57]);
const checksum = packet.reduce(crispLib.crc8Update, 0);
console.log(checksum); // 244
```

```python
from crisplib import crc8_update
state = 0
for byte in [49, 50, 51, 52, 53, 54, 55, 56, 57]:
    state = crc8_update(state, byte)
print(state)  # 244
```

The provider uses polynomial 0x07, processes the high bit first and applies
a final XOR of zero. Both arguments must be integers. A state or octet outside
0–255 returns −1, including large integers. Booleans, strings and fractional
values raise `TypeError`.

## Encode bytes as Base64

The JavaScript console takes a `Uint8Array`, including a view into a larger array. Python takes `bytes`, a list or a tuple of integers from 0 to 255. Each call returns a string in the standard Base64 alphabet. One trailing byte produces two padding characters, and two trailing bytes produce one. Empty input returns an empty string.

```js
const text = crispLib.base64Encode(Uint8Array.of(0, 255)); // "AP8="
const bytes = new Uint8Array(2);
console.log(crispLib.base64DecodeInto(text, bytes), bytes[1]); // 2 255
```

```python
from crisplib import base64_encode, base64_decode_into
text = base64_encode(bytes([0, 255]))
output = [0, 0]
assert text == "AP8=" and base64_decode_into(text, output) == 2
assert output == [0, 255]
```

The worker accepts up to 49,149 source bytes, which produce 65,532 characters. It copies the input to the encoder's private Wasm memory and preserves the caller's data. Excess input raises `RangeError` in JavaScript and `ValueError` in Python. Python rejects noninteger elements (including booleans) with `TypeError` and out-of-range integers with `ValueError`.

## Gregorian month length and date validation

Use `crispLib.daysInMonth(year, month)` in JavaScript or import
`days_in_month` from `crisplib` in Python. Both return 28 through 31
for a proleptic Gregorian year from 1 through 9999 and a month from 1
through 12. February has 28 days in 1900 and 29 days in 2000.

```js
console.log(crispLib.daysInMonth(2000, 2)); // 29
console.log(crispLib.dateValid(2000, 2, 29)); // 1
```

```python
from crisplib import date_valid, days_in_month
print(days_in_month(1900, 2))  # 28
print(date_valid(1900, 2, 29))  # 0
```

Out-of-range integers return zero, including integers whose low 32 bits
happen to encode a valid date. Both language boundaries raise `TypeError`
on invalid types. JavaScript accepts integer `Number` arguments and Python
accepts `int` arguments, excluding booleans.

## Build and replay

Generate the worker module with Clang and a wasm32-capable LLD. The
qualified downstream snapshot uses the LLVM installation in Emscripten
4.0.23. CRC-16 uses a 274-byte import-free module with zero initial memory
pages. [Signed search](search.md#browser-memory-and-cost) uses a separate
394-byte import-free module. The sort Wasm is 617 bytes with no imports,
one initial 64 KiB page and a two-page maximum. Sorting 32,767 integers
uses both pages. The PRNG uses 279 bytes of Wasm, zero imports and zero
initial memory pages. Its SHA-256 is
`cec089b8547f6a4cd616db16c95137c2e07f9a80b7b1a7ef70091038cc3a923a`.
The hexadecimal decoder is a 554-byte import-free Wasm module (SHA-256
`befe3af863a159ee75fca5bcc19805719fafdccb4e45e57ba9019adc9227d8d9`).
It starts with one 64 KiB page and can grow to two.
The GCD provider is a 267-byte Wasm module with zero imports and zero initial memory pages.
The tokenizer with its count and field accessors is 1,954 bytes, imports
no functions or memory, and uses one fixed 64 KiB page. Its SHA-256 is
`ad52152345ebf615b38063160970b8b82cd75d56a9b26dd03d483b612091d17b`.
The INI lookup module is 1,686 bytes with zero imports and one fixed 64 KiB memory page. Its SHA-256 is
`4455c122a126805ba2224e29553e7f908bf262d2ab83c0933cc287a49309cc73`.
The Q8.8 provider occupies 291 bytes, has no imports and starts with zero memory pages. Its SHA-256 is
`4736a0cc98a95f524c7829971d9894240cdc1e4f212415247204b0099a0a4a93`.
The Base64 decoder occupies 797 bytes, imports nothing and starts with a single 64 KiB page. Its maximum is two pages. Its SHA-256 is
`0672285dddfafa85e8e60073372a46f87a86f08c92d4d2529db84b6a01f9cb84`.
The CRC-8/SMBUS provider occupies 289 bytes, imports nothing and starts with zero memory pages. Its SHA-256 is
`f7f8b653004f543b1cc254e4e5bdffe1ec033b1a76c0e79b83a3790c6cbae0e9`.
The Base64 encoder occupies 686 bytes and uses one initial 64 KiB page, with a maximum of two. Its Wasm module has zero imports and SHA-256
`10e945a0b5af5fb912cac560dc6b4409d400134b176b73860fbe92ae308b2acd`.
The calendar 1.1 provider exports both operations in 377 bytes of Wasm with zero imports and zero initial memory pages. Its SHA-256 is `1be4a357319d755df6b3255311a7ee45c228a6cdd229670d16de88c15c16be00`. The generated ES module retains both MIT notices and the inih BSD-3-Clause notice.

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
worker builders. To replay an installed worker, use the matching
CrispLib revision and pass `--integrated` with the corresponding Brickwright
checkout. This checks both installed SDK copies byte for byte before running
the console fixtures. [Base64 encoder integration](https://github.com/CrispStrobe/brickwright/pull/2315) · [CRC-8 integration](https://github.com/CrispStrobe/brickwright/pull/2317) · [calendar integration](https://github.com/CrispStrobe/brickwright/commit/ff5f02df969a9171248174f7dbd84fcfe94f9b9b) · [GCD integration](https://github.com/CrispStrobe/brickwright/pull/2334)

For catalog execution evidence, start a fresh file and export its path in
`CRISPLIB_EVIDENCE`. Set `WASM_CC` to the same Wasm compiler used to build
the supplied module, or pass it as `--cc` to the replay. In evidence mode
the test rebuilds the module in a temporary directory and requires byte
equality before executing any workers. It records each language only after
the worker output and argument checks pass.

Both paths passed in Chromium 151.0.7922.34 with Skulpt 1.2.0. Browser
network access was disabled before launching the workers. The original Base64 encoder qualification ran 40 fresh workers, with two executions per
module and language. The PRNG examples restarted a seeded sequence,
tested all shared vectors and wide integers, then sorted, searched and
checksummed the four generated values in one program.
Both GCD bindings ran the 20 shared vectors in both operand orders, probed the upper limit and wide integer handling, and checked type errors in either argument. Both composed the PRNG and GCD providers, obtaining 9 from the first seeded value, 171, and 72.
The decoder ran the shared positive and negative vectors, a 32,767-byte output, type and Unicode errors, and all five modules in one program.
The tokenizer ran all 27 shared vectors, inspected every field in a nested object, extracted a string using its offsets and composed all six modules in one program.
The INI fixture extracts a hexadecimal payload from a named section, decodes it, tokenizes the resulting JSON array and passes its count through sort, search, PRNG and CRC. It also checks duplicate assignments, a malformed later line, optional and exact capacity, empty strings and the 127-byte boundary.
The Q8.8 fixtures run all 36 shared vectors, reject invalid inputs on both operand positions and pass the scaled JSON token count through sort, search, PRNG and CRC in the eight-module program.
The CRC-8 fixtures check all 24 shared byte transitions, the published 0xF4 checksum and zero residue after Base64 decoding, wide integers and rejected types in either argument.
The Base64 fixtures decode an INI value and checksum its bytes, run the shared canonical and malformed inputs, verify untouched destination suffixes, reject type and Unicode errors and fill 49,149 bytes on the maximum-size path.
The encoder returned the expected strings for all 15 successful shared vectors, including empty input, canonical tails and binary data. It encoded 49,149 bytes, refused 49,150, and passed the encoded JSON to the decoder in a program that exercised all ten modules. The installed overlay and package matched the Base64 encoder SDK. The independent source run used LLVM 19. The installed replay rebuilt both shipped copies byte-for-byte with the LLVM in Emscripten 4.0.23. Each run emitted 20 source-bound catalog records, one per module and worker language.
The calendar fixtures run the month and date vectors, reject wide integers before Wasm conversion and check type errors in each language. [Installed worker qualification](../reports/2026-12-05/date-validation.md)
The sort checks cover the common vectors, input aliases, untouched
sentinels, rejected inputs and a reverse-ordered 32,767-element sequence.
CRC and search replay their existing fixtures in the same production
session and worker builders. Interactive IDE package selection, source
stepping and physical board execution remain open in CLIB14 and CLIB08.

## Lowercase hexadecimal output

In the JavaScript Stage console, `crispLib.hexEncode(Uint8Array.of(0, 128, 255))` returns `"0080ff"`. In Python, import `hex_encode` from `crisplib` and call `hex_encode([0, 128, 255])` for the same result. Both workers preserve the input and accept at most 32,767 bytes per call. The existing hexadecimal decoder accepts the returned text. [API](hex_encode.md) · [Offline worker results](../reports/2026-12-05/hex_encode.md)

## Calculate how many blocks a payload needs

`crispLib.ceilDiv(numerator, denominator)` in JavaScript and
`crisplib.ceil_div(numerator, denominator)` in Python round an integer
quotient up. A final partial block counts as one. An empty payload needs
zero blocks.

```js
const blocks = crispLib.ceilDiv(32767, 128);
console.log(blocks, crispLib.ceilDiv(blocks, 16)); // 256 blocks in 16 batches
```

```python
from crisplib import ceil_div
blocks = ceil_div(32767, 128)
print(blocks, ceil_div(blocks, 16))  # 256 blocks in 16 batches
```

Supply a numerator from 0 to 32,767 and a denominator from 1 to 32,767.
An out-of-range integer, including a zero denominator, returns −1. Booleans,
strings and fractional values raise `TypeError` in both languages.
