# Bounded JSON tokenization in ACK and Cowgol

The input `[1]` produces two tokens, an array and a primitive. A capacity of two succeeds and a capacity of one returns −3. All four language bindings call the same C provider. Capacity limits how many tokens the parser may use. The returned integer is the count or a negative result code. The shared profile accepts up to 127 input bytes and up to 12 tokens. [Public C contract](../include/crisp/json.h) · [Shared examples and result codes](../tests/vectors/json.tsv)

| Caller | Count tokens | Read a token field | Input storage |
| --- | --- | --- | --- |
| ACK Pascal | `cljsontokens(src, length, capacity, result)` | `cljsontokenfield(src, length, index, field, result)` | `cljsondata` is a packed array of 127 characters indexed from 1. |
| ACK Modula-2 | `CrispJSON.cljsontokens(src, length, capacity, result)` | `CrispJSON.cljsontokenfield(src, length, index, field, result)` | `CrispJSON.Text` is a 127-character array indexed from 0. |
| ACK BASIC | `CALL clbjson(A%(0),N%,C%,R%)` | `CALL clbjfield(A%(0),N%,J%,F%,R%)` | Supply N accessible integer elements. The adapter checks octets before narrowing. |
| Cowgol | `ClJsonTokens(&src[0], length, capacity)` | `ClJsonTokenField(&src[0], length, index, field)` | The pointer addresses at least `length` bytes. Length uses `uint16`. Other scalars and the function result use `int16`. |

The token index starts at zero. Fields 0 through 3 return the kind, start offset, end offset and child count respectively. Each field call parses with the full 12-token capacity. A valid field on a missing token returns −4. Kind values are 1 for an object, 2 for an array, 3 for a string and 4 for a primitive. Offsets are bytes measured from the start of the supplied input. The end is exclusive. String spans delimit the contents inside the quotes and preserve source escapes.

For example, `[["ab"]]` has two array tokens followed by a string. For token 2, the four calls return `3, 3, 5, 0`. The string occupies offsets 3 and 4. In a one-based Pascal block, that is `src[4]` and `src[5]`. Every language fixture reads the characters back using the returned offsets, checks the inner array’s child count, and exercises missing, malformed and incomplete inputs. [Pascal](../tests/json-ack/check.p) · [Modula-2](../tests/json-ack/check.mod) · [ACK BASIC](../tests/json-ack/check.bas) · [Cowgol](../tests/json-cowgol/json.cow)

For Pascal and Modula-2, link `bindings/ack/json_adapter.c` and `c/core/json.c` alongside the caller. The generated Pascal type and external declaration come from `json-type.p.inc` and `json-external.p.inc`. The Modula-2 definition imports `CrispTypes.def`. BASIC passes arguments by reference and stores one machine integer per array element. Its adapter checks the bounds, packs the selected prefix into a 127-byte local array, and calls C. Store the result in a separate scalar to retain the input. [Generated declarations](../abi/bindings/ack-v1.json) · [ACK adapter](../bindings/ack/json_adapter.c)

Cowgol programs include `json.coh` from the binding directory for the chosen backend. Cgen calls the C function directly. On EM22 each argument takes two bytes. On EM44 the wrappers widen the unsigned length and signed capacity, token index or field to the four-byte C machine word. Counting passes three arguments and field inspection passes four. On both models the negative results reach the caller as signed integers. [Cgen binding](../bindings/cowgol/cgen/json.coh) · [EM22 binding](../bindings/cowgol/em22/json.coh) · [EM44 binding](../bindings/cowgol/em44/json.coh)

## Executed programs

Each of Pascal, Modula-2 and ACK BASIC passed 27 shared cases on native EM22 and EM44, Wasm-hosted EM22 and EM44, emulated CP/M-80 and DOS86, and Linux i386 under QEMU. Each C-backed language link on native EM22 also checked the unresolved `cl_json_tokens` symbol when the provider was omitted. All 35 six-module applications passed across the seven routes. On each route the callers were C, Pascal with C providers, Pascal with a mixture of native and C providers, Modula-2 and ACK BASIC. A separate Pascal regression retained all five standalone Pascal routines. [ACK tokenizer replay](../tools/test-json-ack.py) · [Combined applications](../tools/test-ack-modules.py) · [Pascal provider selection](../tools/test-ack-pascal-modules.py)

The Cowgol tokenizer fixture and six-module program both passed on nine routes. These comprise native Cgen with alignment traps, Cgen application Wasm, and the seven ACK routes above. The composed program decodes the hexadecimal word `5b315d` in place and passes those three bytes into the tokenizer. The replay checks that omitting the provider fails at link time on every route. [Cowgol fixture](../tests/json-cowgol/json.cow) · [Composed application](../tests/json-cowgol/combined.cow) · [Replay](../tools/test-json-cowgol.py)

The checked Pascal startup on EM trapped when upstream jsmn assigned an unsigned counter minus one to a signed index with an empty token list. The admitted source converts the bounded counter to a signed integer before the subtraction. This yields the parser’s −1 sentinel on both machine models. Empty input, a lone closing bracket, and a leading colon exercise the zero-count path. A leading colon returns zero tokens under the configured jsmn grammar. [Pinned source and reversible edit](../vendor/jsmn/provenance.json)

## Linked image costs

The ACK C measurement links and executes three guest images for each route. The baseline prints `0`. Linking the provider archive without referencing it produced exactly the same bytes. The called image counted two tokens in `[1]`, checked that its primitive starts at offset 1, and printed `2`. The sizes below include the caller change, the provider, any newly pulled-in runtime code and image alignment. [Measurement helper](../tools/measure-json-ack.py) · [C application](../tests/json-ack/size.c)

| Guest target | Baseline and unused archive (bytes) | Called (bytes) | Increase (bytes) |
| --- | ---: | ---: | ---: |
| EM22, native and Wasm runners | 1,581 | 3,423 | 1,842 |
| EM44, native and Wasm runners | 1,803 | 3,893 | 2,090 |
| Linux i386 | 3,842 | 7,172 | 3,330 |
| CP/M-80 | 5,346 | 9,080 | 3,734 |
| DOS86 | 2,924 | 5,180 | 2,256 |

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
