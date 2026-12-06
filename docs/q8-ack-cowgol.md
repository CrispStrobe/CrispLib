# Signed Q8.8 multiplication in ACK and Cowgol

Pass two signed 16-bit raw integers, with 256 representing one. For example, multiplying 384 by −512 returns −768, representing 1.5 × −2 = −3. The operation rounds to the nearest raw integer with halfway values rounded away from zero, then saturates to −32768 through 32767. All six calling forms below take scalars and use zero heap bytes. [Shared vectors](../tests/vectors/q8.tsv)

| Consumer | Call | Provider |
| --- | --- | --- |
| ACK C | `cl_q8_mul_sat(a, b)` | Include `crisp/q8.h` and link `c/core/q8.c`. |
| Standalone ACK Pascal | `clq8mul(a, b)` | Include `pascal/core/q8.p.inc` in the program's routine declarations. |
| C-backed ACK Pascal | `clq8mul(a, b)` | Include `q8-external.p.inc` and link the ACK adapter and C core. |
| ACK Modula-2 | `CrispQ8.clq8mul(a, b)` | Import `CrispQ8` and link the ACK adapter and C core. |
| ACK BASIC | `CALL clbq8(A%,B%,R%)` | Read the result from `R%`. The output may reuse an input variable. Link the ACK adapter and C core. |
| Cowgol | `ClQ8MulSat(a, b)` | Include the backend's `q8.coh` and link the C core. Both arguments and the return type are `int16`. |

The ACK language adapters use the native machine integer. On a 32-bit integer machine, either operand outside the signed 16-bit range returns zero before conversion. The standalone Pascal implementation applies the same rule. C and Cowgol take exact-width arguments. A caller starting with a wider type must validate the range before casting. [Generated declarations](../abi/bindings/ack-v1.json) · [ACK C adapter](../bindings/ack/q8_adapter.c)

The standalone Pascal routine uses 16-bit integers throughout. It separates the absolute operands into integral and fractional bytes, splits the low-byte product into nibbles, and accumulates the negative magnitude against the applicable saturation limit. The special case for −32768 multiplies the other raw operand by −128 with checked endpoints. This avoids negating −32768 or forming a full-width product. [Pascal source](../pascal/core/q8.p.inc)

## Target execution

All 36 shared vectors passed in standalone Pascal and in the C-backed Pascal, Modula-2 and ACK BASIC programs on native EM22, native EM44, Wasm-hosted EM22 and EM44, Linux i386, CP/M-80 and DOS86. Cowgol ran the same cases on those seven routes plus native Cgen with alignment traps and application Wasm under Node. The programs exercise the sign of the return across both EM ABIs. The C-backed foreign-language tests also omit the provider on EM22 and CP/M-80 and require the link to report the missing Q8 symbol. Cowgol requires that diagnostic on each route for the solo and combined programs. [ACK replay](../tools/test-q8-ack.py) · [Cowgol replay](../tools/test-q8-cowgol.py)

The eight-module C program reads a hex seed from JSON in an INI document, generates samples, sorts and searches them, then scales samples with Q8 before computing the CRC. The native Pascal program executes six standalone algorithms. The mixed and all-C-backed Pascal programs, Modula-2, ACK BASIC and Cowgol execute all eight modules. The BASIC program passes the JSON token count to Q8 and overwrites the first operand with the result. [C application](../tests/q8-c/combined.c) · [Pascal application](../tests/ack-pascal/modules.p) · [Modula-2 and BASIC applications](../tests/ack-modules) · [Cowgol application](../tests/q8-cowgol/combined.cow)

## Guest image and stack measurements

The baseline, unused-archive and called-archive programs all ran. Supplying an unused Q8 archive produced byte-identical baseline images on each of the seven routes. The called image multiplies 13 by 128 and prints the rounded 7. Its delta includes the caller change, the extracted provider, selected arithmetic helpers and image alignment. [Archive replay](../tools/measure-q8-ack.py) · [Application](../tests/q8-ack/size.c)

| Guest | Baseline or unused, bytes | Called, bytes | Delta, bytes |
| --- | ---: | ---: | ---: |
| EM22, native and Wasm-hosted | 1,587 | 1,709 | 122 |
| EM44, native and Wasm-hosted | 1,811 | 1,947 | 136 |
| Linux i386 | 3,846 | 4,001 | 155 |
| CP/M-80 | 5,356 | 5,938 | 582 |
| DOS86 | 2,934 | 3,120 | 186 |

The stack application exercises a positive tie, a negative tie and saturation in both directions. It returns silently on success so console routines do not dominate the high-water mark. The native EM measurements find the smallest passing interpreter stack limit and check that one byte less traps. The CP/M emulator traces the guest stack pointer from its initialization through return to the command processor. These whole-application peaks apply to the direct C caller. The CP/M probe leaves 462 bytes of the stock 512-byte stack. [Stack application](../tests/q8-ack/workspace.c) · [Measuring script](../tools/ack_stack_probe.py)

| Guest and metric | Baseline, bytes | Called, bytes | Delta, bytes |
| --- | ---: | ---: | ---: |
| EM22 minimum passing stack limit | 55 | 79 | 24 |
| EM44 minimum passing stack limit | 99 | 131 | 32 |
| CP/M-80 observed maximum stack depth | 20 | 50 | 30 |

The following commands use the SDKs and runner variables prepared by the [ACK workflow](../.github/workflows/ack.yml) and the [Cowgol workflow](../.github/workflows/cowgol.yml).

```sh
for replay in test-q8-ack measure-q8-ack test-ack-pascal-modules test-ack-modules; do
  python3 "tools/$replay.py" --target em22 --target em44 --target linux386 \
    --target cpm --target msdos86 --target em22-wasm --target em44-wasm
done
python3 tools/measure-q8-stack.py --target em22 --target em44 --target cpm
python3 tools/test-q8-fractions.py --target em22 --target em44
python3 tools/test-q8-cowgol.py cgen --sanitize-alignment --cowgol "$COWGOL_SDK"
python3 tools/test-q8-cowgol.py wasm --cowgol "$COWGOL_SDK"
```
