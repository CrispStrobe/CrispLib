# CRC-16 from ACK languages

C, Pascal, Modula-2 and ACK BASIC can use the same compiled C checksum. Pascal also has a standalone implementation that uses only bounded integer arithmetic. The examples start with two 255s, consume ASCII digits 1 through 9 and finish with high byte 41 and low byte 177, or hexadecimal `29b1`.

## Calling the module

Pascal and Modula-2 expose two procedures. `clcrcstep(hi, lo, octet, status)` appends one octet. `clcrcblock(hi, lo, bytes, count, status)` appends the first `count` bytes of a 16-byte block. `hi`, `lo` and `status` are three distinct writable variables of the language's plain signed `INTEGER` type. Each state half and input octet must lie in 0 through 255. A successful call writes status 0. An out-of-range octet, state or count writes status 1 and preserves both state halves. A zero count accepts a valid state and reads no input. All bytes, including zero, contribute to the calculation.

- **ACK Pascal.** Start the source with a line containing `#` to enable ACK's preprocessor. Include `crc16-type.p.inc` after the program header, before declaring variables. Include `crc16-external.p.inc` in the procedure declaration section for the C provider. Include `crc16.p.inc` there for the standalone provider. The buffer type is `clcrcdata`, a packed array of 16 characters indexed from 1. The standalone procedure uses arithmetic on the two octets throughout, with no heap, table, modern RTL or C library implementation of the checksum. Both providers use the same [Pascal program](../tests/ack/check.p).
- **ACK Modula-2.** Import `Block`, `clcrcstep` and `clcrcblock` from `CrispCRC`. Make both `CrispCRC.def` and its shared `CrispTypes.def` available to the frontend. The checked block is an array of 16 characters indexed from 0. [Definition module](../bindings/ack/CrispCRC.def) · [Runnable caller](../tests/ack/check.mod).
- **ACK BASIC.** Use signed integer variables with the `%` suffix and call `CALL clcrcbyte(H%,L%,V%,S%)`. Each argument must be a distinct variable. The adapter accounts for the order in which BASIC pushes addresses. A caller can iterate over a string or an integer array without passing a raw address. [Runnable caller](../tests/ack/check.bas).
- **ANSI C.** Include `<crisp/crc16.h>` and compile `c/core/crc16.c`. The scalar, whole-buffer and streaming functions use the same initial state and polynomial. [C contract tests](../tests/c/crc16.c).

For a C-backed foreign caller, compile the caller, `bindings/ack/crc_adapter.c` and `c/core/crc16.c` for the same target. Select the caller's language runtime explicitly when linking. The following commands run from the CrispLib checkout on a host with a complete ACK installation. They build in a temporary directory because ACK writes intermediate files in its working directory.

```sh
export ACKDIR=/path/to/installed/ack
sdk=$(pwd)
work=$(mktemp -d)
cd "$work"
"$ACKDIR/bin/ack" -mem22 -.p -I"$sdk/pascal/core" -I"$sdk/bindings/ack" \
  -I"$sdk/include" -o checksum "$sdk/tests/ack/check.p" \
  "$sdk/bindings/ack/crc_adapter.c" "$sdk/c/core/crc16.c"
"$ACKDIR/lib/ack/em_int" checksum

"$ACKDIR/bin/ack" -mem22 -.p -DCRISP_PASCAL_ONLY -I"$sdk/pascal/core" \
  -o standalone "$sdk/tests/ack/check.p"
"$ACKDIR/lib/ack/em_int" standalone
```

Each program prints `CRC16 OK`. The checked packed-buffer interface caps a call at 16 bytes. For longer input, carry the state to the next call. The byte operation avoids the block reservation entirely.

## Executed matrix

On 2026-12-05 the five rows below each passed on seven execution routes. The columns give **complete linked test-image bytes** for the native compiler run, including startup, language I/O runtime and the tests. The EM images also passed in CrispWright's full EM interpreter compiled to Wasm, driven from Node. The number of bytes can change with source path, debug records or toolchain settings. Separate module, heap and stack budgets are still open.

| Language and provider | EM44 | EM22 | Linux i386 ELF | 8080 CP/M COM | 8086 DOS COM |
| --- | ---: | ---: | ---: | ---: | ---: |
| ANSI C | 2,391 | 2,045 | 4,558 | 6,043 | 3,380 |
| Pascal, standalone Pascal provider | 4,211 | 3,749 | 8,234 | 8,995 | 6,244 |
| Pascal, C provider | 4,203 | 3,539 | 7,807 | 7,399 | 5,464 |
| Modula-2, C provider | 11,939 | 11,241 | 28,752 | 28,434 | 20,162 |
| ACK BASIC, C provider | 24,600 | 22,466 | 39,173 | 39,100 | 27,448 |

The C tests cover null arguments and output preservation. The same Pascal caller checks both providers against fixed results, including the split after `1234` (`5349`), ASCII `123456789` (`29b1`), the byte sequence `00 80 ff` (`c9f4`) and a full block of `00` through `0f` (`3b37`). It checks empty input, an invalid state, counts of −1 and 17, and four guard words surrounding the three output variables. Modula-2 also passes a packed block containing high bytes. BASIC exercises its integer-by-reference calling convention on the canonical and binary vectors. All three foreign frontends and standalone Pascal also stream every octet from 0 through 255 and require the shared reference result `3fbd`. Two separate EM22 links must fail with the expected diagnostic, one for an omitted C provider and one for an EM44 provider.

The native EM runs used ACK's full interpreter. QEMU user mode 10.0.13 ran the Linux i386 ELF programs. ACK's 8080 emulator ran the CP/M programs and CrispWright's 8086 DOS bench ran the DOS programs. On CP/M the check compares exact guest console output, including CR/LF. The other targets also supply an exit status. The native ACK driver compiled every program, including those subsequently executed under Node/Wasm.

## Reproduction

```sh
python3 tools/test-ack.py --ack "$ACKDIR" --target em44 --target em22
python3 tools/test-ack.py --ack "$ACKDIR" \
  --target linux386 --qemu-i386 /usr/bin/qemu-i386 \
  --target cpm --cpm-runner "$ACK_CPM_EMU" \
  --target msdos86 --brickwright-gui "$CRISP_BRICK_GUI" \
  --target em44-wasm --target em22-wasm --em-package "$CRISP_EM_PACKAGE"
```

The native tests used the [ACK Linux SDK artifact](https://github.com/CrispStrobe/ack/actions/runs/47364995067/artifacts/15860094022) at commit `734ac2999c30323dda7d699130ee4fa4abbd3ff5`. Its tar archive SHA-256 is `1f3e0901753d0369ea7d49a612a2481bbcf364022eb8ea7c944433eebb9cac1a`. The CP/M emulator was built from that same revision. A second local run rebuilt ACK and its platform runtimes from that pin using Clang and reproduced all 35 results, all listed image sizes, and both link refusals. The [CI workflow](../.github/workflows/ack.yml) builds the SDK from pinned source. It selects the platform C, Pascal, Modula-2 and ACK BASIC runtime at link time.

The Node replays used CrispWright commit `f0db9860741b5e24f65a94802cdb37a703de16b0` and bw-board commit `b63701e58f47b949503a0779eb8453bab3262c91`. CrispWright's EM runner manifest identifies ACK commit `d4a11b4828d5b6a0f500d9d63bfef38641b0eb4f`. Its `stage-em-int.wasm` SHA-256 is `1a8b424d065090cb4aa0d45a74516a6dcaeef0da5f069092d081601856793e6a`. These fixtures exercise the existing compiler, language startup and runner interfaces. [Pinned runner setup](../.github/actions/setup-crc-runners/action.yml).

## Editable Pascal checksum on ACK EM44

Build a ZIP with an editable `checksum.p` from the repository root.
Choose the standalone Pascal provider or the linked C89 provider.

```sh
python3 tools/build-pascal-crc.py standalone.zip
python3 tools/build-pascal-crc.py --provider c89 linked.zip
```

The example prints `10673` for `123456789`, or `14736` after changing
the last digit to `8`. The package guides include the files and commands
for running the native and WebAssembly versions.
[Standalone Pascal package](../reports/2026-12-05/pascal-em44-package.md) ·
[C89 provider package](../reports/2026-12-05/pascal-em44-c89-package.md)
