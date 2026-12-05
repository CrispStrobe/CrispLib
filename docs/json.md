# Bounded JSON tokenization

Use `crisp.json` to find values in short ASCII documents on targets with a small memory budget. All nine language consumers can count tokens and inspect their kind, source span and child count. C also offers a single call that writes the complete token table into caller-owned storage. The C89 provider uses the same pinned jsmn implementation on each route. [Public header](../include/crisp/json.h) · [Provider](../c/core/json.c) · [Dependency and notices](../licenses/README.md)

For the input `{"names":["Ada"]}`, a capacity of four succeeds. The key's child is its value. Offsets count bytes from zero, and the end offset is exclusive.

| Token index | Kind | Start | End | Direct children | Source slice |
| ---: | --- | ---: | ---: | ---: | --- |
| 0 | Object (1) | 0 | 17 | 1 | `{"names":["Ada"]}` |
| 1 | String (3) | 2 | 7 | 1 | `names` |
| 2 | Array (2) | 9 | 16 | 1 | `["Ada"]` |
| 3 | String (3) | 11 | 14 | 0 | `Ada` |

String spans exclude the opening and closing quotes. Escapes remain in their original spelling. For example, the token for `"\u0041"` spans six source bytes. Primitive tokens (4) cover the literal spelling. Object child counts represent keys, each of which has its value as a child. Array child counts represent elements. Keys and values each count as tokens.

## Interfaces

| Consumer | Count | Inspect one field |
| --- | --- | --- |
| C | `cl_json_tokens(data, length, capacity)` | `cl_json_token_field(data, length, index, field)` |
| ACK Pascal | `cljsontokens(src, n, cap, result)` | `cljsontokenfield(src, n, index, field, result)` |
| ACK Modula-2 | `CrispJSON.cljsontokens(src, n, cap, result)` | `CrispJSON.cljsontokenfield(src, n, index, field, result)` |
| ACK BASIC | `CALL clbjson(A%(0),N%,C%,R%)` | `CALL clbjfield(A%(0),N%,I%,F%,R%)` |
| Cowgol | `ClJsonTokens(&src[0], n, cap)` | `ClJsonTokenField(&src[0], n, index, field)` |
| CrispBASIC | `FNcljsontokens(n, cap)` | `FNcljsonfield(index, field)` |
| CrispLogo | `cljsontokens n cap` | `cljsonfield index field` |
| Brickwright JavaScript | `crispLib.jsonTokens(text, cap)` | `crispLib.jsonTokenField(text, index, field)` |
| Brickwright Python | `crisplib.json_tokens(text, cap)` | `crisplib.json_token_field(text, index, field)` |

Field selectors are 0 for kind, 1 for start, 2 for end and 3 for direct children. A field lookup on an explicit input reparses it with the full 12-token budget. C callers reading several fields can call `cl_json_parse(data, length, output, capacity)` once and read the resulting `cl_json_token` records directly. Give it room for `capacity` records in storage disjoint from the source. A failure preserves all output, and success preserves slots past the returned count. A null source is accepted with length zero. The output pointer may be null with zero capacity.

CrispBASIC and CrispLogo stage bytes before counting them. Supply sequential indices starting at zero with `FNcljsonput(index, byte)` or `cljsonput index byte`. A successful count makes that document available for successive field reads. Starting a new write or count invalidates the previous document. For a Pascal packed array indexed from one, add one to a byte offset when indexing the original array. [ACK and Cowgol examples](json-ack-cowgol.md) · [BASIC fixture](../tests/json-basic/count.bas) · [Logo fixture](../tests/json-logo/count.lgo)

## Limits and error handling

| Result | Meaning |
| ---: | --- |
| 0 through 12 from a count | The number of tokens produced. Empty input and whitespace alone produce zero. |
| −1 | The tokenizer rejected the input, or a byte falls outside the admitted ASCII profile. |
| −2 | The tokenizer needs more input, such as a closing quote, a closing bracket or a delimiter after a top-level primitive. |
| −3 | The requested token capacity was exhausted. Field lookup uses a capacity of 12. |
| −4 | Length, capacity, token index, field selector or required pointer is outside the API contract, or the staged frontend has no matching document. |

The profile accepts at most 127 bytes. Allowed bytes are tab, LF, CR and printable ASCII (32–126). An embedded NUL returns −1. Capacity may be zero. Twelve nested empty arrays consume all twelve tokens. The thirteenth returns −3. Range checks precede scanning, and the wrapper checks the complete byte input before calling jsmn. For syntax defects and exhaustion in the same text, the parser reports its first encountered error.

The grammar follows jsmn with `JSMN_STRICT`. This tokenizer accepts adjacent roots (`{}[]` produces two tokens), trailing commas (`[1,]` produces two) and some misspelled primitives (`[truth]` produces two). A lone colon produces zero. A final unquoted primitive needs a delimiter (`42` returns −2, while `42 ` yields one token). Applications needing RFC JSON validation, decoded strings, or conversion of numbers must apply those semantics separately. [Shared behavior vectors](../tests/vectors/json.tsv)

## Storage and linkage

The parser uses an automatic array of twelve jsmn tokens, a parser record and fixed local variables. There is no recursion or heap allocation in the provider. For C's single-pass table API, caller storage is additional. The [layout probe](../tests/json-c/layout.c) measured the following sizes in bytes.

| Executed ABI | One public token | jsmn parser record | Twelve internal tokens |
| --- | ---: | ---: | ---: |
| EM22, CP/M-80, DOS86 | 4 | 6 | 96 |
| EM44, Linux i386, Linux x86-64 | 4 | 12 | 192 |

These object sizes account for declared storage. Peak call-stack usage also includes frame overhead, nested calls and any language adapter. An ACK BASIC caller supplies integer elements and its adapter packs them into a local 127-byte buffer. The sequential BASIC and Logo interfaces retain a 127-byte staging buffer. See the [archive measurements](json-ack-cowgol.md) for the cost of linking the provider and the [Brickwright guide](brickwright.md) for the worker interface.

For a C program, compile with the SDK's `include` directory and link `c/core/json.c` from the original SDK layout. The provider includes the vendored header by relative path. The linked program needs the original MIT notices for CrispLib and jsmn. [Source inventory and rebuild checks](../licenses/README.md)
