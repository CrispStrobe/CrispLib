# Greatest common divisor

`crisp.gcd` accepts two integers from 0 through 32,767. It returns their greatest common divisor. Zero paired with a nonzero operand returns that operand, and two zeros return zero. An out-of-range integer returns −1. For example, 84 and 30 give 6. The range and sentinel fit a signed 16-bit integer on both ACK models.

The original MIT C89 and classical Pascal providers use Euclidean division on nonnegative operands. Each iteration replaces the pair with the divisor and remainder. The implementation uses constant scalar storage, no heap, no recursion and no shared state. Only the C-backed routes require the C object.

| Consumer | Example returning 6 | Integration |
| --- | --- | --- |
| C | `crisp_gcd(84, 30)` | Include `<crisp/gcd.h>` and link `c/core/gcd.c` or its archive member. |
| Pascal | `clgcd(84, 30)` | Include `pascal/core/gcd.p.inc` for standalone Pascal. For the C provider, include `bindings/ack/gcd-external.p.inc` and link the adapter and core. |
| ACK Modula-2 | `CrispGCD.clgcd(84, 30)` | Import `CrispGCD` and link `bindings/ack/gcd_adapter.c` and the core. |
| ACK BASIC | `CALL clbgcd(A%,B%,D%)` | Set `A%=84` and `B%=30`. The call writes 6 to `D%`. The result may reuse an input variable. |
| Cowgol | `ClGCD(84, 30)` | Include `gcd.coh` from the Cgen, EM22 or EM44 binding directory. Its signed 32-bit arguments are validated before narrowing on EM22. |
| CrispBASIC | `PRINT ;FNclgcd(84,30)` | Use `--allow-crisplib-gcd --emit-c` for rich or compact compiled output. Set `CRISPLIB_GCD_ROOT` when building the restricted interpreter. |
| CrispLogo | `print crispgcd 84 30` | Set `CRISPLIB_GCD_ROOT` for the interpreter/compiler build or select `--with-crisplib-gcd` for the packaged browser interpreter. |
| Brickwright JavaScript | `crispLib.gcd(84, 30)` | Available in the installed Code-tab worker. |
| Brickwright Python | `from crisplib import gcd`, then `gcd(84, 30)` | The Skulpt worker uses the same freestanding Wasm provider as JavaScript. |

The BBC BASIC and Logo rich numeric routes return −1 for fractional operands. Their compact compilers apply their own integer-expression rules. Logo uses its usual numeric-word conversion. Invalid text produces a language error. JavaScript requires integer-valued Numbers, and Python requires integers. In both workers strings, booleans and fractional values cause a type error. JavaScript BigInt is outside its accepted input type.

The [shared vectors](../tests/vectors/gcd.tsv) include zero, equal operands, powers of two, coprime pairs, consecutive Fibonacci numbers and invalid arguments. The [execution report](../reports/2026-12-05/gcd.md) gives replay commands, tested targets and linked image sizes. The [module descriptor](../abi/modules/gcd.json) maps every consumer to its executable fixture and runner.
