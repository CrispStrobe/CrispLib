# Using the micro PRNG in ACK languages and Cowgol

The caller owns the state. A seed of 1 produces 171, then 29,241, then 5,826. Store each return value to advance the sequence. A seed outside 1 through 30,268 returns 0. The transition requires one signed integer, so programs can independently store several positions in the same cycle. [Algorithm, period and C API](prng.md)

| Caller | Declaration and invocation | Provider |
| --- | --- | --- |
| ACK C | Include `<crisp/prng.h>` and assign `state = cl_prng_next(state)`. | `c/core/prng.c` |
| Standalone ACK Pascal | Include `prng.p.inc` after the program variables. Use `state := clprngnext(state)`. | `pascal/core/prng.p.inc` |
| ACK Pascal with C | Include `prng-external.p.inc` after the variables. Use the same call. | `bindings/ack/prng_adapter.c` and `c/core/prng.c` |
| ACK Modula-2 | Place `CrispPRNG.def` in the module search path. Use `FROM CrispPRNG IMPORT clprngnext;` and `state := clprngnext(state)`. | Same C adapter and core |
| ACK BASIC | Use integer variables in `CALL clbprng(X%,R%)`. A separate `R%` preserves the seed in `X%`. Use `CALL clbprng(X%,X%)` to advance in place. | Same C adapter and core |
| Cowgol | Include `prng.coh` from the binding directory for the selected backend. `ClPrngNext` accepts and returns `int32`. | `c/core/prng.c` |

## ACK Pascal example

This program prints `29241` using the standalone provider.

```pascal
#
program example(output);
var state: integer;
#include "prng.p.inc"
begin
  state := clprngnext(1);
  writeln(clprngnext(state):1)
end.
```

From the CrispLib root, compile the program and run it with the full native EM22 interpreter.

```sh
"$ACKDIR/bin/ack" -mem22 -.p -I"$PWD/pascal/core" -o example.out example.p
"$ACKDIR/lib/ack/em_int" example.out
```

For the C-backed program, change the include to `prng-external.p.inc` and link both C sources. Pascal and Modula-2 pass a native-width integer by value and receive the result in the native integer return slot. BASIC's adapter reads the incoming integer through its reference before writing the answer through the output reference. [Generated Pascal declaration](../bindings/ack/prng-external.p.inc) · [Modula-2 definition](../bindings/ack/CrispPRNG.def) · [Adapters](../bindings/ack/prng_adapter.c)

```sh
"$ACKDIR/bin/ack" -mem22 -.p -I"$PWD/include" -I"$PWD/bindings/ack" \
  -o example.out example.p bindings/ack/prng_adapter.c c/core/prng.c
"$ACKDIR/lib/ack/em_int" example.out
```

## Cowgol example

```cowgol
include "cowgol.coh";
include "prng.coh";
var state: int32 := 1;
state := ClPrngNext(state);
state := ClPrngNext(state);
if state != 29241 then ExitWithError(); end if;
```

The Cgen binding checks the full Cowgol integer before converting to the C provider's native `int`. Direct EM44 uses a four-byte C integer argument and result. Direct EM22 validates the full Cowgol value before passing a two-byte C integer and widens the returned result. This preserves zero for out-of-range inputs such as 65,537 on each route. The native Cgen executable, Node-hosted application Wasm and all seven direct ACK routes executed the same program. [Cowgol test driver](../tools/test-prng-cowgol.py) · [Compiler and runner setup](cowgol.md#replay)

## Execution and reproduction

Each of the four ACK language/provider fixtures ran all 18 shared input/output pairs on native EM22 and EM44, Wasm-hosted EM22 and EM44, Linux i386 in QEMU, emulated CP/M-80 and emulated DOS86. Each exercised −32,768. The 32-bit ACK routes also exercised 65,537. The three C-backed language links on native EM22 refused a missing provider. Cowgol ran the common vectors, signed and wide invalid inputs, a repeated seed, and two successive calls. Every Cowgol route rejected a link with the PRNG provider omitted. [Shared vectors](../tests/vectors/prng.tsv) · [ACK replay](../tools/test-prng-ack.py)

The same seven ACK routes also ran six four-module programs each. These cover direct C, Modula-2, BASIC and three Pascal configurations. Pascal ran with all native modules, with all C providers, and with a native Pascal sort plus the other three C providers. Each guest printed its success marker. Cowgol ran its four-module application on all nine routes. [C application](../tests/prng-c/combined.c) · [Pascal](../tests/ack-pascal/modules.p) · [Modula-2](../tests/ack-modules/all.mod) · [BASIC](../tests/ack-modules/all.bas) · [Cowgol](../tests/prng-cowgol/combined.cow)

Use the runner environment and pinned toolchains from the ACK and Cowgol workflows. Run the following from the CrispLib root. [ACK workflow](../.github/workflows/ack.yml) · [Cowgol workflow](../.github/workflows/cowgol.yml)

```sh
for replay in test-prng-ack test-ack-modules test-ack-pascal-modules measure-prng-ack; do
  python3 "tools/$replay.py" --ack "$ACKDIR" --target em22 --target em44 \
    --target em22-wasm --target em44-wasm --em-package "$CRISP_EM_PACKAGE" \
    --target linux386 --qemu-i386 "$(command -v qemu-i386)" \
    --target cpm --cpm-runner "$ACK_CPM_EMU" \
    --target msdos86 --brickwright-gui "$CRISP_BRICK_GUI"
done
python3 tools/test-prng-cowgol.py cgen --cowgol "$COWGOL_SDK" --sanitize-alignment
python3 tools/test-prng-cowgol.py wasm --cowgol "$COWGOL_SDK"
```

Each direct C size measurement executed a baseline program, the same program linked with an unused archive, and an application calling the archived PRNG. The baseline and unused images matched byte for byte on every route. The delta includes the calling code. [Size fixture](../tests/prng-c/size.c) · [Measurement driver](../tools/measure-prng-ack.py)

| Linked image bytes | EM22 | EM44 | Linux i386 | CP/M-80 | DOS86 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline / unused archive | 1,865 | 2,145 | 4,130 | 5,658 | 3,176 |
| Calling the archived PRNG | 1,915 | 2,289 | 4,268 | 5,984 | 3,262 |
| Added bytes | 50 | 144 | 138 | 326 | 86 |

Native and Wasm-hosted EM interpreters ran the same target images and produced the same output and byte counts.
