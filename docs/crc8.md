# Streaming CRC-8/SMBUS

Start with a checksum of zero. For each octet in transmission order, replace the checksum with the result of the update call. The final state is the checksum. The ASCII bytes of `123456789` give decimal 244 (`0xf4`). Appending that checksum to the same message gives zero. An empty input keeps the initial state of zero.

| Parameter | Value |
| --- | --- |
| Width | 8 bits |
| Polynomial | `0x07` (the implicit leading term gives `0x107`) |
| Initial value and final XOR | Zero |
| Input and output reflection | Both disabled |
| Valid state and octet | Integers 0 through 255, inclusive |
| Invalid integer argument | Returns −1 |
| State ownership | Caller owns one byte of algorithm state. Each call is independent. |

## Language calls

| Consumer | Update one byte |
| --- | --- |
| C89, C99, C11 | Include `<crisp/crc8.h>` and call `state = crisp_crc8_update(state, octet);`. Link `c/core/crc8.c`. |
| Classical Pascal | `state := clcrc8(state, octet)`. Include `pascal/core/crc8.p.inc` for the standalone routine, or use the generated external declaration and link the ACK C adapter and core. |
| ACK Modula-2 | `FROM CrispCRC8 IMPORT clcrc8;` then `state := clcrc8(state, octet)`. |
| ACK BASIC | `CALL clbcrc8(S%, B%, S%)`. The output can share storage with the input state. |
| Cowgol | Include `"crc8.coh"` for the selected backend and call `state := ClCrc8Update(state, octet);`. The signed 16-bit interface carries every byte and the error result. |
| CrispBASIC | `state%=FNclcrc8(state%,octet%)`. Select `--allow-crisplib-crc8` for compilation. `CRISPLIB_CRC8_ROOT` selects the supplier for an interpreter Wasm build. Native BBCSDL uses the supplied DEF FN and SYS shim. |
| CrispLogo | `make "state crispcrc8 :state :octet`. Set `CRISPLIB_CRC8_ROOT` for the host build or use `--with-crisplib-crc8` for the browser build. |
| Brickwright JavaScript | `state = crispLib.crc8Update(state, octet);` works in the offline Code tab. |
| Brickwright Python | `from crisplib import crc8_update` then `state = crc8_update(state, octet)`. |

The C provider uses unsigned intermediate arithmetic and a fixed eight-iteration loop. The standalone Pascal provider feeds the input bits into a separate register update using multiplication, division remainders and comparisons that fit a 16-bit integer. Neither implementation needs a table, heap allocation or global state.

C and ACK accept their declared integer types. The rich BASIC and Logo routes return −1 for fractional numbers and retain their language's type diagnostic for text. JavaScript and Python raise `TypeError` for non-integers and booleans. Both browser wrappers check range before crossing the Wasm boundary, so wide integers cannot wrap into valid bytes.

## Example

A caller can pause between bytes, save its checksum, and continue with the next part of a message. This C89 function accepts two independent input chunks.

```c
#include <crisp/crc8.h>
#include <stddef.h>

static int feed(int state, const unsigned char *data, size_t length)
{
    while (length != 0) {
        state = crisp_crc8_update(state, *data++);
        --length;
    }
    return state;
}

int example(void)
{
    static const unsigned char first[] = {49, 50, 51, 52};
    static const unsigned char rest[] = {53, 54, 55, 56, 57};
    return feed(feed(0, first, sizeof(first)), rest, sizeof(rest)); /* 244 */
}
```

The [shared vectors](../tests/vectors/crc8.tsv) include intermediate states, high-bit input and both argument limits. The [qualification report](../reports/2026-12-05/crc8.md) records measured target costs, consumer revisions and the commands to reproduce the results.
