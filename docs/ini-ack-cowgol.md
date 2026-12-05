# INI value lookup in ACK and Cowgol

To look up `mode` in section `ui`, pass the bytes of `ui\nmode\n[ui]\nmode=blue`. Each `\n` denotes a single LF byte. With capacity four and field −1 the result is four. With field zero the result is 98, the ASCII byte for `b`. With field three it is 101 for `e`. Capacity three returns −3 on either a length or a byte request. The INI reader validates the complete document before returning the first matching value. A malformed line following a match therefore returns −1. [Shared examples](../tests/vectors/ini-lookup.tsv) · [C public interface](../include/crisp/ini.h)

| Consumer | Lookup expression or statement | Caller storage |
| --- | --- | --- |
| ACK Pascal | `clinifield(src, length, capacity, field, result)` | `clinidata`, a packed array of 127 characters indexed from 1 |
| ACK Modula-2 | `CrispINI.clinifield(src, length, capacity, field, result)` | `CrispINI.Request`, a 127-character array indexed from 0 |
| ACK BASIC | `CALL clbini(A%(0),N%,C%,F%,R%)` | At least N readable integer elements beginning at the first element supplied |
| Cowgol | `ClIniField(&src[0], length, capacity, field)` | At least `length` readable bytes. Length, capacity, field and return value are `int16`. |

Pascal and Modula-2 link the generated declaration, `bindings/ack/ini_adapter.c` and `c/core/ini.c`. BASIC uses the same adapter and provider. Its adapter validates the full machine integer before packing each element into a local 127-byte buffer. Keep the result separate from the input to read further bytes. Cowgol includes `ini.coh` from the binding directory for the selected backend. The two EM bindings use the platform word and pointer sizes. EM44 sign-extends each scalar argument before calling the provider. Cgen, native and compiled-Wasm callers link the C89 provider. [ACK schema](../abi/bindings/ack-v1.json) · [ACK adapter](../bindings/ack/ini_adapter.c) · [Cowgol binding directories](../bindings/cowgol)

## Executed routes

Pascal, Modula-2 and ACK BASIC each passed 30 shared cases on native EM22 and EM44, Wasm-hosted EM22 and EM44, Linux i386 under QEMU, emulated CP/M-80 and DOS86. Inputs cover a whole 127-byte request and a 128-byte refusal, the exact value capacity and one byte short, empty and missing values, repeated keys and a malformed document after a match. The negative link test on EM22 omitted the provider and required the unresolved `cl_ini_field` symbol. ACK BASIC also exercised an out-of-range integer whose low bits resemble a valid byte. [ACK replay](../tools/test-ini-ack.py) · [Three source fixtures](../tests/ini-ack)

Cowgol passed the 30 cases through native Cgen with alignment checks, standalone application Wasm under Node and the seven ACK routes. Each single-module and combined application also exercised the missing-provider link control. Its seven-module example reads an INI digit and uses it as the token budget when parsing JSON decoded from hex. The ACK C application reads a JSON string from INI, extracts its hex-encoded seed, generates numbers, sorts and searches them, and checks the CRC. Mixed and C-backed Pascal, Modula-2 and ACK BASIC composed the two parsers on all seven routes. The five-module standalone Pascal program ran alongside the C-backed integrations. [Cowgol applications](../tests/ini-cowgol) · [C application](../tests/ini-c/combined.c) · [Pascal replay](../tools/test-ack-pascal-modules.py) · [Other ACK callers](../tools/test-ack-modules.py)

## Guest image and stack measurements

For each target, the archive replay executed the baseline C image, an image linked with an unused INI archive and a program which read the length and byte of a one-byte value. Adding the unused archive produced the same image bytes as the baseline in all seven runs. The increases below include the called provider, the caller change, any runtime code the linker selected and image alignment. [Archive measurement](../tools/measure-ini-ack.py) · [Caller](../tests/ini-ack/size.c)

| Executed guest | Baseline and unused archive, bytes | With lookup, bytes | Increase, bytes |
| --- | ---: | ---: | ---: |
| EM22, native and Wasm-hosted | 1,581 | 2,693 | 1,112 |
| EM44, native and Wasm-hosted | 1,803 | 2,987 | 1,184 |
| Linux i386 | 3,842 | 6,109 | 2,267 |
| CP/M-80 | 5,346 | 7,995 | 2,649 |
| DOS86 | 2,924 | 4,548 | 1,624 |

The direct C stack probe ran `cl_ini_lookup` and `cl_ini_field` with a 127-byte request and a 122-byte value. It checked the final byte, preserved an output guard byte, and exercised insufficient capacity, missing-key and malformed-input paths. Input and output used static storage so the numbers below describe the complete application's stack with those buffers outside it. For EM, the script finds the smallest interpreter `-s` limit that runs to completion and verifies the next lower limit traps. For CP/M it measures from the stack top installed by the stock startup to the lowest observed 8080 stack pointer, recording registers at every instruction. [Stack fixture](../tests/ini-ack/workspace.c) · [Measuring script](../tools/measure-ini-stack.py)

| Target and metric | Baseline, bytes | With lookup, bytes | Difference, bytes |
| --- | ---: | ---: | ---: |
| EM22 minimum passing stack limit | 251 | 389 | 138 |
| EM44 minimum passing stack limit | 351 | 575 | 224 |
| CP/M-80 observed whole-program stack depth | 82 | 318 | 236 |

On CP/M-80 the measured direct C application left 194 bytes of the stock 512-byte stack. A caller's stack-resident buffers and language adapter add their own requirements. The measured difference includes overlap between the baseline runtime's peak and the parser's peak.

With the pinned SDK and runners installed by CI, repeat the lookup and capacity probes using the following commands. [ACK workflow](../.github/workflows/ack.yml) · [Cowgol workflow](../.github/workflows/cowgol.yml)

```sh
for replay in test-ini-ack measure-ini-ack test-ack-modules test-ack-pascal-modules; do
  python3 "tools/$replay.py" --target em22 --target em44 --target linux386 \
    --target cpm --target msdos86 --target em22-wasm --target em44-wasm
done
python3 tools/measure-ini-stack.py --target em22 --target em44 --target cpm
python3 tools/test-ini-cowgol.py cgen --cowgol "$COWGOL_SDK" --sanitize-alignment
python3 tools/test-ini-cowgol.py wasm --cowgol "$COWGOL_SDK"
```
