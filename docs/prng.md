# Deterministic micro PRNG

Use `cl_prng_next` when a game, lesson or test needs the same small sequence on different machines. Keep the state in the caller. Starting at 1 produces 171, 29241, 5826 and 27638. Saving the most recent value is sufficient to resume the sequence.

```c
#include <crisp/prng.h>
#include <stdio.h>

int main(void)
{
    int state = 1;
    int i;
    for (i = 0; i < 4; ++i) {
        state = cl_prng_next(state);
        printf("%d\n", state);
    }
    return 0;
}
```

From the SDK root, build the example with `clang -std=c89 -pedantic-errors -Iinclude example.c c/core/prng.c -o example`.

## State and period

| Property | Contract |
| --- | --- |
| C signature | `int cl_prng_next(int state)` |
| Valid input | Any integer from 1 through 30,268, inclusive |
| Next state | `(171 × state) mod 30269` |
| Invalid integer | Returns 0, which stays 0 on subsequent calls. Select a valid seed to restart. |
| Period | All 30,268 valid states form one cycle. Different seeds choose different starting positions on that cycle. |
| Storage and services | One caller-owned integer per stream. The provider uses no heap, persistent data, clock or system entropy. |

The small state makes each next output predictable from the last. Use the module for repeatable examples and tests. The recurrence is the first component of the Wichmann–Hill generator. The original three-component generator also combines two other recurrences to produce a floating-point result. [Wichmann and Hill, Algorithm AS 183 (1982)](https://doi.org/10.2307/2347988)

The C89 and classical Pascal implementations exploit `30269 = 171 × 177 + 2`. For every valid seed, `171 × (state mod 177)` is at most 30,096, and `2 × (state div 177)` is at most 342. Subtracting the second term from the first fits in a signed 16-bit integer. A negative intermediate is brought back into range by adding the modulus. This avoids overflowing a target's 16-bit multiplication. [C implementation](../c/core/prng.c) · [Standalone Pascal](../pascal/core/prng.p.inc)

## Language entry points

| Consumer | Advance a state | Build and input details |
| --- | --- | --- |
| C | `state = cl_prng_next(state)` | Compile the header and provider shown above. |
| Pascal | `state := clprngnext(state)` | Standalone Pascal and the C-backed external function share a signature. [ACK guide](prng-ack-cowgol.md) |
| Modula-2 | `state := CrispPRNG.clprngnext(state)` | Import the generated definition module and link the C adapter. [ACK guide](prng-ack-cowgol.md) |
| ACK BASIC | `CALL clbprng(S%,S%)` | Call by reference. A separate second variable preserves the input. [ACK guide](prng-ack-cowgol.md) |
| Cowgol | `state := ClPrngNext(state);` | The binding accepts an `int32` and preserves the input-range check on EM22. [Cowgol guide](prng-ack-cowgol.md#cowgol-example) |
| CrispBASIC | `s%=FNclprngnext(s%)` | Opt in for emitted C. Native BBCSDL uses a shim and the restricted browser interpreter runs BASIC source. [BASIC guide](prng-basic-logo.md#crispbasic) |
| CrispLogo | `make "s clprngnext :s` | Available in the opted-in interpreter and both compiler profiles. The compact literal range includes every valid seed. [Logo guide](prng-basic-logo.md#crisplogo) |
| Brickwright JavaScript | `state = crispLib.prngNext(state)` | Requires an integer Number. [Worker guide](brickwright.md#repeatable-pseudorandom-sequences) |
| Brickwright Python | `state = prng_next(state)` | Import from `crisplib`. Non-integers and booleans raise `TypeError`. [Worker guide](brickwright.md#repeatable-pseudorandom-sequences) |

## Verification and size

The host test compares every signed 16-bit input with Python's arbitrary-precision multiplication and modulo. A separate walk visits every valid state exactly once before it returns to 1. The ACK domain test checks the same 65,536 inputs with an addition-only Pascal oracle. It exercises both the standalone Pascal implementation and the C provider through the Pascal external call on EM22, EM44, Linux i386 and CP/M-80. [Host test](../tools/test-prng-core.py) · [Independent target oracle](../tests/prng-domain/domain.p)

```sh
python3 tools/test-prng-core.py
python3 tools/test-prng-domain.py --target em22 --target em44
```

The second command needs an ACK SDK in `ACKDIR`. Additional runner paths for Linux i386 and CP/M-80 appear in the [ACK workflow](../.github/workflows/ack.yml). The direct C test application grew by 50 bytes on EM22, 144 on EM44, 138 on Linux i386, 326 on CP/M-80 and 86 on DOS86. An unused archive left all five target images byte-identical to baseline. The Wasm-hosted EM interpreters also executed the EM22 and EM44 images. [Measurements and commands](prng-ack-cowgol.md#execution-and-reproduction)

On Linux x86-64, Clang 19.1.7 with `-std=c89 -Oz -ffreestanding -fno-asynchronous-unwind-tables -fstack-usage` emitted 58 bytes of machine code, zero static frame bytes and no undefined symbols in the PRNG object. The separately measured Brickwright provider uses 279 bytes of Wasm, zero imports and zero initial linear-memory pages. [Worker build and measurements](brickwright.md#build-and-replay) · [All-consumer execution record](../reports/2026-12-05/README.md)
