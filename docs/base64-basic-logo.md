# Decoding Base64 in CrispBASIC and CrispLogo

Both languages call the C89 decoder. Each running program owns one 124-byte buffer. Stage standard-alphabet Base64 text, validate it with a declared output capacity, and read the decoded bytes. The buffer can hold up to 93 decoded bytes. A successful first read replaces the staged text with the binary result. Subsequent reads take constant time.

| Operation | CrispBASIC | CrispLogo |
| --- | --- | --- |
| Stage one input octet | `FNclb64put(index,byte)` | `clb64put index byte` |
| Begin an empty request | `FNclb64put(-1,0)` | `clb64put (0 - 1) 0` |
| Get the decoded length | `FNclb64read(capacity,-1)` | `clb64read capacity (0 - 1)` |
| Read a decoded octet | `FNclb64read(capacity,index)` | `clb64read capacity index` |

Input index zero begins a fresh request. Append at consecutive indices up to 123. A successful write returns zero. A new program starts empty. A malformed request returns −1, as does a byte outside the integral range 0–255. A valid request that exceeds the declared capacity returns −2. Its encoded text remains available, so the caller can retry with a larger capacity. Reading a field beyond the decoded result returns −3. An invalid write index, an append after finalization, an out-of-range capacity or field, or a read after a failed write returns −4. Restart an invalidated request with index zero or the empty-request operation. Accepted capacities are 0–93 and accepted fields are −1–92.

The [BASIC example](../tests/base64-basic/decode.bas) and [Logo example](../tests/base64-logo/decode.lgo) stage `AP+A`, retry a short destination, and read the three byte values 0, 255 and 128. Both fixtures also demonstrate empty input and rejection of a write after finalization.

## Installed routes

- **CrispBASIC.** Compile with `--emit-c --allow-crisplib-base64`, add the CrispLib root and its `include` directory to the C compiler include path, and link `c/core/base64.c`. For native BBCSDL append the numbered [BASIC functions](../bindings/basic/base64-interpreter.bas) and load the [native SYS adapter](../bindings/basic/base64-interpreter.c) linked with the same C source. Set `CRISPLIB_BASE64_ROOT` when building the Wasm interpreter to include both reporters in the packaged runtime. [Frontend PR #103](https://github.com/CrispStrobe/crispbasic/pull/103)
- **CrispLogo.** Configure CMake with `-DCRISPLIB_BASE64_ROOT=/path/to/CrispLib` for the host interpreter and compiler. Link emitted C99 or C89 with `c/core/base64.c` using the same include directories. Select `--with-crisplib-base64` when building the browser interpreter from the reviewed source inventory in `core/crisplib`. [Frontend PR #46](https://github.com/CrispStrobe/CrispLogo/pull/46)

The [replay](../tools/test-base64-basic-logo.py) tests the 31 [shared vectors](../tests/vectors/base64.tsv), the two fixtures, malformed final padding bits, late errors, payloads with NUL and high bytes, and decoding with a short capacity. Compiled host executables must fail to link when the provider is removed. The programs run in the native interpreters, host C99 and C89 builds, WASI under Node, EM22, EM44, Linux i386, CP/M-80 and packaged Chromium workers. Both all-nine programs feed a decoded byte to hexadecimal decoding. The [composed Logo fixture](../tests/base64-logo/combined.lgo) uses the scalar sort and search reporters to fit the CP/M application with its existing 4 KiB stack reservation.
