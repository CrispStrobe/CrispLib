# Count the set bits in a 16-bit word

Pass the high octet first and the low octet second. Each integer must be between 0 and 255 inclusive. The result is the number of one bits, from 0 to 16, or −1 if either octet is out of range. Two octets let a signed 16-bit Pascal or BASIC caller express every possible word.

For example, the CRC-16/CCITT-FALSE of the ASCII bytes of `123456789` is `0x29b1`. Its octets are 41 and 177. They have three and four one bits, so the answer is seven.

| Caller | Public call | Provider selection |
| --- | --- | --- |
| C | `crisp_popcount16(41, 177)` | Include `<crisp/popcount16.h>` and link `c/core/popcount16.c`. |
| Pascal | `clpopcount16(41, 177)` | Compose `pascal/core/popcount16.p.inc` for standalone Pascal. ACK can also include `bindings/ack/popcount16-external.p.inc` and link the C adapter and core. |
| ACK Modula-2 | `CrispPop16.clpopcount16(41, 177)` | Import `CrispPop16` and link `bindings/ack/popcount16_adapter.c` and the core. |
| ACK BASIC | `CALL clbpop16(H%,L%,N%)` | Put 41 and 177 in the input variables. The third variable receives 7. It may alias an input. |
| Cowgol | `ClPopcount16(41, 177)` | Include `popcount16.coh` for Cgen, EM22 or EM44, then link the C provider for that target. |
| CrispBASIC | `FNclpopcount16(41,177)` | Use `--allow-crisplib-popcount16` when compiling, or the corresponding interpreter provider. |
| CrispLogo | `print clpopcount16 41 177` | Select `CRISPLIB_POPCOUNT16_ROOT` for the host, or `--with-crisplib-popcount16` for the browser package. |
| Brickwright JavaScript | `crispLib.popcount16(41, 177)` | Available in the installed Code-tab console worker. |
| Brickwright Python | `from crisplib import popcount16`, then `popcount16(41, 177)` | Available in the installed Skulpt console worker. |

In JavaScript and Python, a noninteger, including a boolean, raises a type error. An out-of-range integer returns −1 before the WebAssembly call. The rich Logo and BBC BASIC numeric interfaces return −1 for a fractional octet. Their compact compiler profiles retain their normal integer-expression diagnostics. The C API takes machine integers and checks both before converting to unsigned arithmetic.

The C89 core needs no table or heap. It clears one set bit per iteration, so it performs at most sixteen iterations. The classical Pascal core works on the two octets using division and remainder by two. It needs at most eight iterations and all its intermediate values fit a signed 16-bit integer.

Pascal-P5 also consumes the standalone source. Changing the low octet from 177 to 176 produced 6 in its native and offline browser interpreters. [P5 replay](../reports/2026-12-05/popcount16-p5.md)

The [shared vectors](../tests/vectors/popcount16.tsv) include zero, all bits set, alternating bits, the CRC example and invalid operands in both positions. The [execution report](../reports/2026-12-05/popcount16.md) gives the consumer pins, linked image sizes and stack measurements.
