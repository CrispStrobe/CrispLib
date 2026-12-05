# Integer ceiling division

Use ceiling division to count blocks, sectors or batches when a final partial block still occupies one slot. A 32,767-byte payload requires 256 blocks of 128 bytes. Those blocks fill 16 batches of 16. A zero-byte payload needs zero blocks.

The numerator accepts integers from 0 through 32,767. The denominator accepts integers from 1 through 32,767. Both bounds are inclusive. The result is the smallest nonnegative integer whose product with the denominator covers the numerator. An integer outside either domain returns −1, including a zero denominator.

| Consumer | Call returning 256 | Integration |
| --- | --- | --- |
| C89 | `cl_ceildiv(32767, 128)` | Include `<crisp/ceildiv.h>` and link `c/core/ceildiv.c`. |
| Classical Pascal | `clceildiv(32767, 128)` | Include `pascal/core/ceildiv.p.inc` for standalone Pascal. For ACK's C-backed provider, include `ceildiv-external.p.inc` and link `ceildiv_adapter.c` and the C core. |
| ACK Modula-2 | `CrispCeilDiv.clceildiv(32767, 128)` | Import `CrispCeilDiv` and link the ACK adapter and C core. |
| ACK BASIC | `CALL clbceildiv(N%,D%,R%)` | Set `N%=32767` and `D%=128`. The result may reuse either input variable. |
| Cowgol | `ClCeilDiv(32767, 128)` | Include `ceildiv.coh` from the Cgen, EM22 or EM44 binding directory and link the corresponding C provider. Operands and result use signed 32-bit values at the Cowgol boundary. |
| CrispBASIC | `PRINT ;FNclceildiv(32767,128)` | Compile with `--allow-crisplib-ceildiv`. Set `CRISPLIB_CEILDIV_ROOT` to the SDK directory to build the browser interpreter. |
| CrispLogo | `print clceildiv 32767 128` | Set `CRISPLIB_CEILDIV_ROOT` for the host interpreter and compiler. Browser interpreter builds use `--with-crisplib-ceildiv`. The compiler supports rich C99, compact C89 and standalone JavaScript. |
| Brickwright JavaScript | `crispLib.ceilDiv(32767, 128)` | Run in the JavaScript Stage console. |
| Brickwright Python | `ceil_div(32767, 128)` | Use `from crisplib import ceil_div` in the Python Stage console. |

CrispBASIC's and CrispLogo's rich numeric paths return −1 for fractional operands. Their compact emitters use the frontend's integer-expression rules. Logo applies its ordinary numeric-word conversion. Brickwright JavaScript and Python raise `TypeError` for fractional numbers, strings and booleans. Both validate wide integer inputs before passing them to Wasm.

The strict C89 core handles zero separately and computes `1 + (numerator - 1) / denominator` for positive inputs. The standalone Pascal function divides first and adds one when multiplying the quotient back gives less than the numerator. Both fit a signed 16-bit integer throughout. The providers allocate zero heap bytes and retain no state between calls. Original provider and binding sources use the project MIT license. [License](../LICENSE) · [Shared vectors](../tests/vectors/ceildiv.tsv) · [Executable fixtures](../abi/modules/ceildiv.json) · [Qualification and measured costs](../reports/2026-12-05/ceildiv.md)
