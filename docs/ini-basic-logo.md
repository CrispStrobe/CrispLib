# INI lookup in CrispBASIC and CrispLogo

Both frontends expose bounded lookup without passing native memory addresses.
Write the ASCII section, LF, key, LF and INI document, up to 127 bytes in
total. Index zero begins a new request. Supply consecutive indices and check
each put result. A successful put returns zero. A non-byte value returns −1,
and an out-of-order index returns −4. Either error invalidates the request
until the next write at index zero.

| Operation | CrispBASIC | CrispLogo |
| --- | --- | --- |
| Write a byte | `r%=FNcliniput(i%,b%)` | `make "r cliniput :i :b` |
| Get the selected value length | `n%=FNclinifield(cap%,-1)` | `make "n clinifield :cap (0 - 1)` |
| Read a value byte | `b%=FNclinifield(cap%,i%)` | `make "b clinifield :cap :i` |

For the global key `x` in `x=7`, stage the six bytes 10, 120, 10, 120, 61
and 55. With capacity 1, the length is 1 and field zero returns 55, the byte
for `7`. With capacity zero this same lookup returns −3. Each field lookup
validates the complete staged document. A missing key returns −2, malformed
input returns −1, and a field past the end of the selected value returns −4.
The staging buffer remains available for repeated reads.

The [BASIC fixture](../tests/ini-basic/lookup.bas) and
[Logo fixture](../tests/ini-logo/lookup.lgo) read both characters of the
section-local value `ok`. The [shared vectors](../tests/vectors/ini-lookup.tsv)
also exercise duplicate keys, CRLF and comments, invalid bytes, capacity
boundaries and a malformed line after a match.

## Build and run

| Route | Configuration |
| --- | --- |
| Compiled BASIC | Pass `--allow-crisplib-ini --emit-c`. Compile the generated rich C99 or compact C89 with the SDK root and `include` as include directories and link `c/core/ini.c`. |
| Native BBCSDL | Append [the numbered wrappers](../bindings/basic/ini-interpreter.bas). Compile [the native SYS adapter](../bindings/basic/ini-interpreter.c) with the provider and load it into the interpreter. Reserve lines 57000–57170 and `clinistarted%`. |
| Restricted BASIC browser | Set `CRISPLIB_INI_ROOT` to the SDK root when running `node scripts/build-wasm.mjs` in CrispBASIC. A JSON-enabled build may select both roots. |
| Native and compiled Logo | Configure CMake with `-DCRISPLIB_INI_ROOT=/path/to/CrispLib`. The native interpreter and both compiler profiles expose the reporters. Link generated C with the same provider and include paths as BASIC. |
| Interpreted Logo browser | Stage the SDK inputs under `core/crisplib` as described in the Logo guide and pass `--with-crisplib-ini` to `scripts/build_wasm.py`. |

Single-program interpreters and standalone generated executables each have a
127-byte staging array plus an integer length. A new BASIC run or Logo session
evaluation clears the staged length. Reuse begins at byte zero. The lookup's
own stack usage is additional. The compact CP/M application fixtures select
the 4,096-byte application stack used by the other composed modules.

The normal BASIC browser build, release staging and offline HTML carry both
the CrispLib MIT and inih BSD-3-Clause notices. The Logo packager includes and
verifies both texts in the offline browser archive. Applications distributing
their own native or Wasm binaries need those same texts.

[Installed BASIC guide](https://github.com/CrispStrobe/crispbasic/blob/47b5d743321f248590f3248efcb77d962b9b7664/COMPILER.md#bounded-ini-lookup) ·
[Installed Logo guide](https://github.com/CrispStrobe/CrispLogo/blob/c246620e6b16518bcfe081160d1c0cd4b08280cb/docs/LOGO-COMPILER.md#bounded-ini-lookup) ·
[Execution replay](../tools/test-ini-basic-logo.py)
