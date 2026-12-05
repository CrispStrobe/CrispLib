# Using CRC-16 from Cowgol

Include `cowgol.coh` and `crc16.coh`. The selected binding supplies the
initial state and a typed byte-update function. A caller can stream data
from input or process an array, including zero bytes. The return value
becomes the next state.

```cowgol
include "cowgol.coh";
include "crc16.coh";

var state: uint16 := CL_CRC16_INITIAL;
state := ClCrc16Byte(state, 0xff);
print_hex_i16(state);
print_nl();
```

The example prints `ff00`. Use the directory `bindings/cowgol/cgen`,
`bindings/cowgol/em44` or `bindings/cowgol/em22` on the Cowgol include path
according to the compiler backend. The EM wrappers marshal narrowly typed
Cowgol values into the C calling convention of their respective word model.
All three bindings call the exported `cl_crc16_byte` in `c/core/crc16.c`.

## Build an application

With the extracted desktop SDK in `COWGOL_SDK`, run these commands from
CrispLib's root, replacing the sample path with your program as needed.

```sh
python3 "$COWGOL_SDK/bin/cowgol" --emit c -I bindings/cowgol/cgen \
  tests/cowgol/crc16.cow -o app.c
clang -std=c89 -pedantic-errors -Iinclude -c c/core/crc16.c -o crc16.o
clang -std=gnu99 -fno-strict-aliasing -fwrapv -Iinclude \
  -include crisp/crc16.h app.c crc16.o -o app
./app
```

For example, to produce a CP/M-80 application from the same source with a
built Cowgol checkout in `COWGOL` and an ACK installation in `ACKDIR`:

```sh
export ACKDIR
"$ACKDIR/bin/ack" -mcpm -c.k -Iinclude -o crc16.k c/core/crc16.c
python3 "$COWGOL/scripts/build-em.py" --model em22 --target cpm \
  --ack "$ACKDIR/bin/ack" -I bindings/cowgol/em22 \
  --link crc16.k tests/cowgol/crc16.cow -o sample.com
```

## Executed routes

The fixture prints the CRC of empty input, ASCII `123456789` and bytes
`00 80 ff`. The expected hex values are `ffff`, `29b1` and `c9f4`.
The last value can be reproduced independently with
`binascii.crc_hqx(bytes([0, 128, 255]), 65535)` in Python. For each
route, the test first omits the C provider and requires the linker to
identify the missing symbol. It then links the real provider and runs
the result. CP/M and DOS have an exact CRLF output expectation.

| Test route | Compiler and executable | Execution |
| --- | --- | --- |
| `cgen` | released Linux x86-64 Cowgol SDK 0.1.0 → C, Clang 19.1.7 | Linux x86-64 |
| `wasm` | same SDK → C, Emscripten 4.0.23 | generated application Wasm and JS loader in Node 24.22.3 |
| `em44` | Cowgol EM44 and ACK C | ACK full EM interpreter |
| `em22` | Cowgol EM22 and ACK C | ACK full EM interpreter |
| `em44-wasm`, `em22-wasm` | Cowgol EM44 / EM22 and ACK C | Brickwright's packaged full EM interpreter compiled to Wasm, isolated worker in Node |
| `linux386` | Cowgol EM44 and ACK C → static Linux i386 ELF | QEMU user mode 10.0.13 |
| `cpm` | Cowgol EM22 and ACK C → CP/M .COM | Brickwright's packaged ACK 8080 emulator through its worker API in Node |
| `msdos86` | Cowgol EM22 and ACK C → MS-DOS .COM | Brickwright's DOS debug bench in Node, 8086 mode, normal exit 0 |

Cgen used the Linux x86-64 [SDK 0.1.0 release](https://github.com/CrispStrobe/cowgol/releases/tag/cowgol-sdk-v0.1.0),
whose archive SHA-256 is `44c51aa85db8c1b27f0a56e9d44f857a1eaf15faa02d5e0df110210b85412cbc`.
The EM stages came from [Cowgol b84c89c2](https://github.com/CrispStrobe/cowgol/tree/b84c89c26694bdb34fba1f37517949404ff2f1ff).
The ACK tools came from [734ac299](https://github.com/CrispStrobe/ack/tree/734ac2999c30323dda7d699130ee4fa4abbd3ff5),
Linux Actions artifact `15860094022`, SHA-256 `1f3e0901753d0369ea7d49a612a2481bbcf364022eb8ea7c944433eebb9cac1a`.
All seven ACK-backed Cowgol routes also passed with an independently built and
relocated compiler, full EM interpreter and target libraries from that same
revision using Clang 19.1.7.
Brickwright's [f0db9860 checkout](https://github.com/CrispStrobe/brickwright/tree/f0db9860741b5e24f65a94802cdb37a703de16b0)
supplied both emulator entry points. Its CP/M runner verifies the package
assets against its manifest (SHA-256 `9f1dfd52c60370381ce4e70827e2d4cfb372578dff0e95234cfe20cef4fca1d9`).
The DOS bench used [bw-board b63701e5](https://github.com/CrispStrobe/bw-board/tree/b63701e58f47b949503a0779eb8453bab3262c91).
These runs exercise the emulation backends. IDE package selection, browser
UI execution and physical boards need separate evidence.

## Replay

The test harness takes local tool paths. For EM routes, build these stages
in the pinned Cowgol checkout using the prerequisites in its build guide.
The [consumer workflow](../.github/workflows/cowgol.yml) runs all nine routes
and builds the ACK toolchain from pinned source.

```sh
python3 scripts/build-native.py \
  bin/cowfe-for-em-with-ncgen bin/cowbe-for-em-with-ncgen \
  bin/cowlink-for-em-with-ncgen bin/cowfe-for-em22-with-ncgen \
  bin/cowbe-for-em22-with-ncgen bin/cowlink-for-em22-with-ncgen \
  bin/cowwrap-with-ncgen
```

Run the desired tests from CrispLib's root. The two Cgen rows use the
extracted SDK, and the remaining rows use the checkout containing those stages.

```sh
python3 tools/test-cowgol.py cgen --cowgol "$COWGOL_SDK"
python3 tools/test-cowgol.py wasm --cowgol "$COWGOL_SDK" --emcc emcc
python3 tools/test-cowgol.py em44 --cowgol "$COWGOL" --ack "$ACKDIR"
python3 tools/test-cowgol.py em22 --cowgol "$COWGOL" --ack "$ACKDIR"
python3 tools/test-cowgol.py em44-wasm --cowgol "$COWGOL" --ack "$ACKDIR" \
  --runner-package "$BRICKWRIGHT/overlay/scratch-gui/static/ack-wasm-cpm"
python3 tools/test-cowgol.py em22-wasm --cowgol "$COWGOL" --ack "$ACKDIR" \
  --runner-package "$BRICKWRIGHT/overlay/scratch-gui/static/ack-wasm-cpm"
python3 tools/test-cowgol.py linux386 --cowgol "$COWGOL" --ack "$ACKDIR" --qemu-i386 qemu-i386
python3 tools/test-cowgol.py cpm --cowgol "$COWGOL" --ack "$ACKDIR" \
  --runner-package "$BRICKWRIGHT/overlay/scratch-gui/static/ack-wasm-cpm"
python3 tools/test-cowgol.py msdos86 --cowgol "$COWGOL" --ack "$ACKDIR" \
  --brickwright-gui "$BRICKWRIGHT/overlay/scratch-gui"
```
