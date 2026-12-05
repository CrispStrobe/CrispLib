# Bounded JSON token counts in ACK and Cowgol

The input `[1]` produces two tokens, an array and a primitive. A capacity of two succeeds and a capacity of one returns −3. All four language bindings call the same C provider. Capacity limits how many tokens the parser may use. The returned integer is the count or a negative result code. The shared profile accepts up to 127 input bytes and up to 12 tokens. [Public C contract](../include/crisp/json.h) · [Shared examples and result codes](../tests/vectors/json.tsv)

| Caller | Call | Input storage |
| --- | --- | --- |
| ACK Pascal | `cljsontokens(src, length, capacity, result)` | `cljsondata` is a packed array of 127 characters indexed from 1. Length, capacity and result use native integers. |
| ACK Modula-2 | `CrispJSON.cljsontokens(src, length, capacity, result)` | `CrispJSON.Text` is a 127-character array indexed from 0. |
| ACK BASIC | `CALL clbjson(A%(0),N%,C%,R%)` | The caller supplies at least N accessible integer elements. With valid length and capacity, elements outside the octet range return −1 before conversion. |
| Cowgol | `result := ClJsonTokens(&src[0], length, capacity);` | The pointer addresses at least `length` bytes. Length uses `uint16`. Capacity and result use `int16`. |

For Pascal and Modula-2, link `bindings/ack/json_adapter.c` and `c/core/json.c` alongside the caller. The generated Pascal type and external declaration come from `json-type.p.inc` and `json-external.p.inc`. The Modula-2 definition imports `CrispTypes.def`. BASIC passes arguments by reference and stores one machine integer per array element. Its adapter checks the bounds, packs the selected prefix into a 127-byte local array, and calls C. Store the result in a separate scalar to retain the input. [Generated declarations](../abi/bindings/ack-v1.json) · [ACK adapter](../bindings/ack/json_adapter.c)

Cowgol programs include `json.coh` from the binding directory for the chosen backend. Cgen calls the C function directly. The EM22 wrapper supplies three two-byte arguments, while EM44 widens the unsigned length and signed capacity and supplies three four-byte arguments. On both models the negative results reach the caller as signed integers. [Cgen binding](../bindings/cowgol/cgen/json.coh) · [EM22 binding](../bindings/cowgol/em22/json.coh) · [EM44 binding](../bindings/cowgol/em44/json.coh)

## Executed programs

Each of Pascal, Modula-2 and ACK BASIC passed 27 shared cases on native EM22 and EM44, Wasm-hosted EM22 and EM44, emulated CP/M-80 and DOS86, and Linux i386 under QEMU. Each C-backed language link on native EM22 also checked the unresolved `cl_json_tokens` symbol when the provider was omitted. All 35 six-module applications passed across the seven routes. On each route the callers were C, Pascal with C providers, Pascal with a mixture of native and C providers, Modula-2 and ACK BASIC. A separate Pascal regression retained all five standalone Pascal routines. [ACK tokenizer replay](../tools/test-json-ack.py) · [Combined applications](../tools/test-ack-modules.py) · [Pascal provider selection](../tools/test-ack-pascal-modules.py)

The Cowgol tokenizer fixture and six-module program both passed on nine routes. These comprise native Cgen with alignment traps, Cgen application Wasm, and the seven ACK routes above. The composed program decodes the hexadecimal word `5b315d` in place and passes those three bytes into the tokenizer. The replay checks that omitting the provider fails at link time on every route. [Cowgol fixture](../tests/json-cowgol/json.cow) · [Composed application](../tests/json-cowgol/combined.cow) · [Replay](../tools/test-json-cowgol.py)

The checked Pascal startup on EM trapped when upstream jsmn assigned an unsigned counter minus one to a signed index with an empty token list. The admitted source converts the bounded counter to a signed integer before the subtraction. This yields the parser’s −1 sentinel on both machine models. Empty input, a lone closing bracket, and a leading colon exercise the zero-count path. A leading colon returns zero tokens under the configured jsmn grammar. [Pinned source and reversible edit](../vendor/jsmn/provenance.json)

## Linked image costs

The ACK C measurement links and executes three guest images for each route. The baseline prints `0`. Linking the provider archive without referencing it produced exactly the same bytes. Calling `cl_json_tokens` on `[1]` produced `2`. The sizes below include the caller change, the provider, any newly pulled-in runtime code and image alignment. [Measurement helper](../tools/measure-json-ack.py) · [C application](../tests/json-ack/size.c)

| Guest target | Baseline and unused archive (bytes) | Called (bytes) | Increase (bytes) |
| --- | ---: | ---: | ---: |
| EM22, native and Wasm runners | 1,581 | 3,359 | 1,778 |
| EM44, native and Wasm runners | 1,803 | 3,807 | 2,004 |
| Linux i386 | 3,842 | 6,888 | 3,046 |
| CP/M-80 | 5,346 | 8,869 | 3,523 |
| DOS86 | 2,924 | 4,994 | 2,070 |

With the ACK SDK and runners prepared by the workflows, these commands repeat the language and size measurements. The Cowgol workflow supplies the route-specific SDK and runner arguments for all nine routes. [ACK workflow](../.github/workflows/ack.yml) · [Cowgol workflow](../.github/workflows/cowgol.yml)

```sh
for replay in test-json-ack test-ack-modules test-ack-pascal-modules measure-json-ack; do
  python3 "tools/$replay.py" --ack "$ACKDIR" --target em22 --target em44 \
    --target em22-wasm --target em44-wasm --em-package "$CRISP_EM_PACKAGE" \
    --target linux386 --qemu-i386 "$(command -v qemu-i386)" \
    --target cpm --cpm-runner "$ACK_CPM_EMU" \
    --target msdos86 --brickwright-gui "$CRISP_BRICK_GUI"
done
python3 tools/test-json-cowgol.py cgen --cowgol "$COWGOL_SDK" --sanitize-alignment
python3 tools/test-json-cowgol.py wasm --cowgol "$COWGOL_SDK"
```
