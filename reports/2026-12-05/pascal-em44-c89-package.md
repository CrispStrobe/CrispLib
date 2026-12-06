# Editable Pascal CRC using the C89 provider on ACK EM44

The [CrispLib route](../../abi/pascal/crc16-em44-c89.json) supplies an editable Pascal main that calls the C89 CRC implementation through ACK's Pascal foreign procedure declarations. The shared template, generated type and external declarations come from the five-module supplier base `505ecb6803dff500fe5f908851c3946592f7439c`. The ZIP carries all application source inputs, both public headers, the MIT license, original vector table, ABI regression, source map and compiler request. The ACK compiler and EM interpreter are installed separately.

## Reproduce the SDK

From the CrispLib checkout, using Python 3.10 or later, Node 24 and an ACK SDK with EM44 support, run

```sh
python3 tools/build-pascal-crc.py --provider c89 crc16-em44-c89.zip
python3 tools/build-pascal-crc.py --verify --provider c89 crc16-em44-c89.zip
python3 -m zipfile -e crc16-em44-c89.zip relocated-sdk
(cd relocated-sdk && "$ACKDIR/bin/ack" -mem44 -O1 -.p -Iinclude checksum.p bindings/ack/crc_adapter.c c/core/crc16.c -o checksum.out && "$ACKDIR/lib/ack/em_int" checksum.out)
```

This prints `10673`. Edit the input string in `relocated-sdk/checksum.p` from `123456789` to `123456788` and repeat the last command to obtain `14736`.

| Measured item | Bytes | SHA-256 |
| --- | ---: | --- |
| SDK ZIP (13 members, 13,682 uncompressed bytes) | 8,117 | `f23d235f688f094262bb82162306ecf2c81c9a1de59efd93e40522447b140e7c` |
| Original editable checksum.p | 2,046 | `d267ed7280d7149157ef17d87b9f68adf658e88c3b91140eb900792e3850909b` |
| Linked EM44 image, canonical input | 3,509 | `a57af92db7c3319a515dad638e4387f95a304ad2afb51470ccf27d94ba4f8509` |
| Linked EM44 image, edited input | 3,509 | `6f438d228cb11a82a7ed26608cf70cbcb95056c7783d0de4134daf1c72a8ddb8` |

Python 3.12.16 with zlib 1.3.2 built two byte-identical ZIPs. An extracted package compiled after the test removed its build source tree. The tests refused changed archive members, stale provider bytes, a wrong model, an invalid request and an unknown schema. A failed rebuild preserved the previous archive. ACK mapped the malformed declaration at composed line 9 to `bindings/ack/crc16-external.p.inc` line 2. The map records the digest of the unedited composed source.

## Native and worker execution

The same four programs compiled to identical bytes with the native Linux x86-64 SDK at `734ac2999c30323dda7d699130ee4fa4abbd3ff5` and the candidate public Node/Wasm compiler. The native and Wasm full EM interpreters ran each image with exit code zero and empty stderr.

| Input | EM44 bytes | Output checked |
| --- | ---: | --- |
| Editable lesson | 3,509 | `10673` |
| Final digit changed to 8 | 3,509 | `14736` |
| All seven [published vectors](../../tests/vectors/crc16.tsv) | 7,039 | Each byte-step and block result matched the vector, including empty input, all 256 octets, two non-default seeds and zero residue. Every byte and block call overwrote the sentinel status with 0. |
| [Guarded ABI fixture](../../tests/ack/check.p) | 3,987 | `CRC16 OK` after testing invalid octets, bounds, state preservation and neighboring variables. |

A separate replay ran the five existing modules in ACK Pascal, Modula-2 and BASIC on EM22 and EM44 with both native and Wasm interpreters. All 15 fresh consumer records passed catalog validation. The combined five-module C, Modula-2, BASIC and Pascal fixtures also passed on those four runners. The five-module saved catalog validates all 45 recorded module/consumer pairs, and the binding generator verifies 22 declarations.

The native linker rejected the missing C implementation and an EM22 object supplied to the EM44 link. The worker refused the absent provider and an EM22 provider declaration. The [offline Chromium receipt](pascal-c89-chromium.json) records compilation and execution of the canonical example, the edit and the restored original using the same published SDK inputs. Chromium 151.0.7922.34 installed the compiler, closed the serving origin, then loaded the compiler in a fresh offline page. It rejected two malformed provider requests, recompiled successfully and matched the native image bytes on every run.

## Compiler identity and editor handoff

The browser comparison used the [ACK #172 candidate](https://github.com/CrispStrobe/ack/pull/172). Its compiler facade and runtime at `f7c64b6163c7a17caedbdcd2064f9e93c5cae6f8` run the unmodified compiler stages and EM interpreter from the `734ac299` release. The qualification package is reconstructed locally for testing. Its manifest SHA-256 is `5522d379ddb525e30e27bb6d7ae80984e3249df6135b246be1bf67cb32d078a9`. The [dedicated PR workflow](../../.github/workflows/pascal-em44.yml) pins the archive digest and source revision, reproduces the candidate and runs the following two replays. A successful workflow uploads both verified SDK ZIPs, the Chromium receipt and their SHA-256 list as `pascal-crc-em44-sdk`.

```sh
python3 tests/pascal/test-em44-package.py --ack "$ACKDIR" --em-package "$ACK_BROWSER_PACKAGE" --wasm-compiler "$ACK_BROWSER_PACKAGE"
python3 tests/pascal/test-em44-c89-browser.py relocated-sdk "$ACK_BROWSER_PACKAGE" --ack "$ACKDIR" --receipt chromium.json
```

The second replay uses Python Playwright 1.62.0 and Chromium. For a released compiler, set `ACK_BROWSER_PACKAGE` to the extracted package and confirm `targetDetails.em44.pascalCProviderVersion === 1`. The browser client reads the five entries in `compilerFiles`, replaces `files["checksum.p"]` with the current editor text and passes `{...compilerRequest, files}` to `compile`. The ACK driver selects the Pascal startup and compiles both C translation units. The route uses 4-byte words and pointers and the C89 byte and 16-bit unsigned width checks in the shipped headers.

[Brickwright #2318](https://github.com/CrispStrobe/brickwright/pull/2318) exposes the standalone provider. [Brickwright #2322](https://github.com/CrispStrobe/brickwright/pull/2322) adds capability-gated C89 selection and independently verified the edited SB3 in a fresh Chromium context against the candidate compiler. User-facing availability still requires a published compiler pin and rendered Code/Controller qualification on that pin. EM22 SDK packaging and per-application stack and heap measurements remain open.
