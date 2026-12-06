# Integer square root

Use this routine when a measurement is stored as a squared integer and the result must fit the same way on a 16-bit machine and in a browser. For every integer from 0 through 32,767, it returns the largest integer whose square is at most the input. Thus 32,760 gives 180, while 32,761 through 32,767 give 181. An integer outside the domain returns −1.

| Caller | Example returning 181 | Provider or switch |
| --- | --- | --- |
| C89 | `cl_isqrt(32761)` | Include `<crisp/isqrt.h>` and link `c/core/isqrt.c`. |
| Classical Pascal | `clisqrt(32761)` | Include `pascal/core/isqrt.p.inc` for standalone Pascal. ACK callers can instead include `isqrt-external.p.inc` and link the ACK adapter with the C provider. |
| ACK Modula-2 | `CrispISqrt.clisqrt(32761)` | Import `CrispISqrt` and link `isqrt_adapter.c` with the C provider. |
| ACK BASIC | `CALL clbisqrt(X%,R%)` | Set `X%=32761`. The result may reuse the input variable. |
| Cowgol | `ClISqrt(32761)` | Include `isqrt.coh` for Cgen, EM22 or EM44. The API takes a signed 32-bit argument on all three. |
| CrispBASIC | `PRINT ;FNclisqrt(32761)` | Compile with `--allow-crisplib-isqrt`. Use `CRISPLIB_ISQRT_ROOT` to build the restricted interpreter. |
| CrispLogo | `print clisqrt 32761` | Enable the provider for the interpreter/C emitters or package the browser interpreter with `--with-crisplib-isqrt`. |
| Brickwright JavaScript | `crispLib.isqrt(32761)` | Available in the JavaScript Code-tab worker. |
| Brickwright Python | `from crisplib import isqrt` then `isqrt(32761)` | Available in the Skulpt Code-tab worker. |

The rich BASIC and Logo numeric paths return −1 for a fraction. Logo accepts numeric words according to its ordinary numeric conversion. The compact compiler profiles use their integer-expression rules. The JavaScript worker requires an integer-valued Number. Python requires an integer and rejects booleans. Both workers raise `TypeError` for a fraction or string and return −1 for an out-of-range integer before conversion to WebAssembly. Logo's standalone JavaScript emitter diagnoses the optional C reporter as outside its supported profile. The packaged Logo browser interpreter runs the reporter.

The C provider extracts one result bit per iteration using shifts, addition and subtraction. It takes eight iterations for a valid input. The independent Pascal provider uses binary search between 0 and 181. Its largest squared trial is 32,761, within a signed 16-bit integer. Both providers use local scalar variables and require zero heap bytes.

[Shared vectors](../tests/vectors/isqrt.tsv) · [Catalog and runnable fixtures](../abi/modules/isqrt.json) · [Execution results, package pins and sizes](../reports/2026-12-05/isqrt.md)
