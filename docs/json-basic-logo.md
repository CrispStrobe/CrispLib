# Bounded tokenization in CrispBASIC and CrispLogo

Compact BASIC and Logo programs can pass JSON without passing memory addresses or allocating a string. Put each source byte at its consecutive zero-based index, beginning with zero. Check the result of each put. It returns zero on success, −1 for a value outside the byte domain and −4 for an out-of-order or out-of-range index. Up to 127 bytes fit in the staging area. A new put at index zero starts a new document.

After the last byte, pass the staged length and a token capacity from 0 through 12. A successful count opens that document for field reads until the next put or count. Each field lookup reparses the retained bytes using the C provider. Empty input can be counted with zero length and capacity. A failed count invalidates the previous result. Inspection before a successful count returns −4. The [common API](json.md) defines the four field selectors and the exact grammar.

| Operation | CrispBASIC | CrispLogo |
| --- | --- | --- |
| Store an octet | `r%=FNcljsonput(i%,b%)` | `make "r cljsonput :i :b` |
| Count tokens | `n%=FNcljsontokens(length%,cap%)` | `make "n cljsontokens :length :cap` |
| Read a field | `x%=FNcljsonfield(index%,field%)` | `make "x cljsonfield :index :field` |

For the three ASCII bytes of `[7]`, stage 91, 55 and 93. Counting with capacity 2 reports two tokens. Reading fields 1 and 2 of token 1 gives the byte span [1, 2), which selects the character `7`. The [BASIC](../tests/json-basic/count.bas) and [Logo](../tests/json-logo/count.lgo) examples exercise a nested object and array, a missing token, an invalid field, and invalidation after another put.

## Selecting the provider

* **CrispBASIC compilation** uses `--allow-crisplib-json --emit-c`. The rich C99 and compact C89 generators emit checked calls. Compile the result with both the CrispLib root and `include` on the include path and link `c/core/json.c`.
* **Native BBCSDL** uses [numbered FN wrappers](../bindings/basic/json-interpreter.bas) and the [native SYS adapter](../bindings/basic/json-interpreter.c). Reserve lines 58000–58210, the three public FN names, `FNcljsonarg`, `PROCcljsonstart` and `cljsonstarted%`. The first call after a BASIC `RUN` clears the adapter state.
* **Restricted BASIC browser** builds with `CRISPLIB_JSON_ROOT=/path/to/CrispLib node scripts/build-wasm.mjs`. Its evaluator accepts the three scalar reporters and calls the C tokenizer linked into the interpreter. The build matches the exact qualified provider hashes. Runtime capabilities remain subject to the restricted host's existing controls.
* **Logo** enables `-DCRISPLIB_JSON_ROOT=/path/to/CrispLib` in the host CMake build. The native interpreter, rich compiler and compact compiler expose the same reporters. Generated C uses the same include paths and provider as BASIC. The browser builder accepts `--with-crisplib-json` with the source layout described in the downstream compiler guide.

The qualified frontend revisions are [CrispBASIC PR 98](https://github.com/CrispStrobe/crispbasic/pull/98) and [CrispLogo PR 41](https://github.com/CrispStrobe/CrispLogo/pull/41). [BASIC compiler and build instructions](https://github.com/CrispStrobe/crispbasic/blob/08fc845839ec54779753560eea2d33f7e530b5e9/COMPILER.md#bounded-json-tokenization) · [Logo compiler and build instructions](https://github.com/CrispStrobe/CrispLogo/blob/f1f14810281800cf052ed12cd3cc493911e17af7/docs/LOGO-COMPILER.md#bounded-json-tokenization)

## Execution and distribution

The [replay](../tools/test-json-basic-logo.py) exercised the 27 common vectors in both interpreters, rich C99 and compact C89 native executables, Node/WASI, ACK EM22 and EM44, Linux i386 under QEMU, CP/M-80, and interpreted Chromium workers. It checks missing-provider linkage and composes six modules, using the hex decoder's written count as the tokenizer's capacity. The two CP/M programs use the existing 4,096-byte application stack reservation. Linked-image growth and the parser's local data sizes are documented in the [common resource report](json-ack-cowgol.md#linked-image-costs).

A three-run native BBCSDL program and a four-evaluation Logo host session exercise reuse of a single interpreter process. Each verifies that a previous program's partially staged input and last successful token result are cleared. The restricted BASIC worker accepts one program per Wasm instance.

The restricted BASIC build places CrispLib's and jsmn's MIT notices in its runtime folder. Release staging verifies both notices and adds them to the flat release and SHA256SUMS. Bundling that release to a single headless HTML file verifies and embeds both full texts. The Logo browser build records notice hashes, and its package verifier checks both texts in the offline archive. The Chromium Logo replay loads the worker from a relocated, verified archive. Native or application-Wasm consumers packaging their own linked outputs must carry the [CrispLib license](../LICENSE) and [jsmn license](../vendor/jsmn/LICENSE).
