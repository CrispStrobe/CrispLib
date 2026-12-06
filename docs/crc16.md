# CRC-16/CCITT-FALSE

The module processes octets in input order. It uses polynomial `0x1021`,
initial state `0xffff`, no input or output reflection, and final XOR `0`.
The ASCII bytes for `123456789` give `0x29b1`. The bytes `00 80 ff`
give `0xc9f4`. Applications choose the encoding when passing text.

## C API

Include `<crisp/crc16.h>` and compile `c/core/crc16.c` once for the target
and ABI of the caller. This example uses explicit byte values so the result
is independent of the source character set.

```c
#include <crisp/crc16.h>

int main(void)
{
    const cl_u8 data[] = {0x00, 0x80, 0xff};
    cl_u16 checksum;
    if (cl_crc16(data, sizeof data, &checksum) != CL_OK)
        return 1;
    return checksum == 0xc9f4U ? 0 : 2;
}
```

```sh
clang -std=c89 -pedantic-errors -Iinclude app.c c/core/crc16.c -o app
./app
```

| Entry point | Contract |
| --- | --- |
| `cl_crc16(data, length, result)` | Starts at `CL_CRC16_INITIAL`. Returns `CL_OK` and writes the checksum on success. |
| `cl_crc16_update(state, data, length, result)` | Continues a previous checksum. A zero-length update writes the incoming state. |
| `cl_crc16_byte(state, octet)` | Returns the new unsigned 16-bit state. Both inputs are C scalars and the caller owns the state. |

`length` is the number of readable octets. `data` may be null when length
is zero. `result` must point to a writable, properly aligned `cl_u16`.
A null result or a nonzero length with null data returns
`CL_INVALID_ARGUMENT`. On failure a supplied result keeps its prior
value. On success the function finishes reading the input before storing
the result. The core uses eight bit iterations per octet, no look-up
table, no dynamic allocation and no mutable global state.

## Consumer entry points

| Consumer | Application interface | Replay |
| --- | --- | --- |
| C | `cl_crc16`, `cl_crc16_update`, `cl_crc16_byte` | [Host C tests](../tools/test-core.py), [ACK C tests](ack-crc16.md) |
| Pascal | `clcrcstep`, `clcrcblock` with high/low state octets. Select the standalone Pascal implementation or the C provider when compiling. | [Pascal and ACK guide](ack-crc16.md) |
| Modula-2 | Import typed procedures and the fixed buffer type from `CrispCRC`. | [ACK guide](ack-crc16.md) |
| ACK BASIC | The language's external `CALL` convention passes the variables for the two state octets, input octet and status. | [Runnable BASIC program](../tests/ack/check.bas) |
| Cowgol | Include `crc16.coh` for the selected backend, then use `ClCrc16Byte(state, octet)`. | [Cowgol guide](cowgol.md) |
| CrispBASIC | `FNclcrc16(state, octet)` in compiled and interpreted programs. The restricted browser interpreter uses the BASIC provider. | [BBC BASIC guide](basic-logo.md#bbc-basic) |
| CrispLogo | `clcrc16hi hi lo octet` and `clcrc16lo hi lo octet`, usable on the compact integer profile. | [Logo guide](basic-logo.md#logo) |
| Brickwright JavaScript | `crispLib.crc16(bytes[, state])` and `crispLib.crc16Byte(state, octet)` in a console worker with the generated SDK. | [Worker guide](brickwright.md) |
| Brickwright Python | `from crisplib import crc16, crc16_byte` in the Skulpt console worker with the generated SDK. | [Worker guide](brickwright.md) |

## Measurement and cross-checks

On Linux x86-64 with Debian Clang 19.1.7, `-Oz`, function/data sections
and linker garbage collection, the measured byte-update example added
95 bytes to GNU `size`'s text column. Initialized data and BSS were
unchanged. The whole executable grew by 72 bytes (15,688 to 15,760).
The unused buffer entry points were absent from the linked symbol table.
These measurements include the change to the call site and depend on
the specific linker and target.

```sh
python3 tools/test-core.py
python3 tools/measure-crc16.py
python3 tools/check-catalog.py
```

The host tests compare the fixed vectors to Python's independent
`binascii.crc_hqx`, exercise every split point, and try one byte for each
of the 65,536 possible incoming states. Each compiler/worker replay uses
real language source. Hardware costs, especially reserved stack and
address-space-specific budgets, require separate measurements.

## Qualification receipts

The [CRC-16 input inventory](../abi/qualification/crisp.crc16.json) binds all nine catalog consumers to SHA-256 hashes of the shared headers and vectors and their respective adapters, replay helpers and worker inputs. The existing replays emit these hashes after execution. `python3 tests/catalog/test-coverage.py` exercises stale receipt rejection; synthetic catalog tests are not execution evidence. Historical JSONL records without the inventory remain historical; regenerate records by running the four CI workflows on the exact candidate revision. No change to the CRC API or target ABI is required.
