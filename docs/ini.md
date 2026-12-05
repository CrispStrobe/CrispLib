# Bounded INI lookup

`crisp.ini` reads one value from an in-memory INI document. The same inih r63 stream parser runs behind all nine interfaces. For example, looking up section `ui` and key `color` in `[ui]\ncolor = blue\n` yields four bytes spelling `blue`. C copies the value into caller storage in one pass. Scalar interfaces can read its length and then individual bytes. The Brickwright consoles return the value as a string. [Source and redistribution notices](../licenses/README.md)

## Wire format and limits

The low-level request consists of the section name, LF, the key name, LF, then the document. For the example above the complete request is `ui\ncolor\n[ui]\ncolor = blue\n`. Use an empty section name to query global keys. The two separators, names and document count toward the 127-byte input limit. The section and key may each occupy up to 31 bytes. Keys must contain at least one byte. Query names are literal, case-sensitive bytes. Supply the key as it appears after its surrounding whitespace is trimmed.

| Property | Behavior |
| --- | --- |
| Input encoding | Printable ASCII and horizontal tab. LF separates lines. The document also accepts CR, including CRLF endings. NUL, DEL, vertical tab and high bytes are invalid even in comments. |
| Sections | Section names are the bytes between the opening and closing brackets. Internal whitespace, including spaces next to brackets, is significant. A missing closing bracket is malformed. inih ignores text following the closing bracket on the same line. An empty section heading switches to global keys. |
| Assignments | Either `key=value` or `key:value`. Leading and trailing whitespace around keys and values is removed. Empty values are valid. An empty key, a document section or key longer than 31 bytes, and a noncomment line without an assignment or section heading are malformed. |
| Comments | Leading whitespace may precede a full-line `;` or `#` comment. Whitespace followed by `;` starts an inline comment. An internal `#` or a semicolon directly following a value character remains literal. Quotes are ordinary value characters. |
| Duplicates and continuation | The first matching assignment wins, including an empty first value. Multiline continuation is disabled. Indented assignments are parsed as assignments. |
| Validation | A later malformed line takes precedence over an earlier match, a missing key or insufficient capacity. inih internally counts document lines starting at one. The public API reports one syntax status for all malformed lines. |

## C ABI

```c
#include <crisp/ini.h>

int main(void)
{
    static const unsigned char request[] = "ui\ncolor\n[ui]\ncolor = blue\n";
    unsigned char value[4];
    int n = cl_ini_lookup(request, sizeof(request) - 1, value, sizeof(value));
    /* On success, value holds 'b', 'l', 'u', 'e'. */
    return n == 4 ? 0 : 1;
}
```

`cl_ini_lookup(request, length, output, capacity)` returns the length on success and writes exactly that many bytes. An exact-fit output is sufficient. Write a terminator yourself if the application needs a C string. Capacity counts value bytes and ranges from zero to 127. A nonzero capacity requires a valid destination. With zero capacity, an empty value succeeds even with a null destination. A failed lookup preserves all output bytes. Output can start at the request address for in-place extraction or occupy disjoint storage.

`cl_ini_field(request, length, capacity, field)` uses the same capacity and error rules. Pass −1 as the field to obtain the value length. Pass a zero-based index to obtain an unsigned byte. Each field call parses the document again. The core stores the successful value's offset into the input and length, so the copy API needs no temporary value array. [Public header](../include/crisp/ini.h) · [Provider](../c/core/ini.c)

| Result | Meaning |
| ---: | --- |
| 0 or greater | Value length, or the selected byte for a field read. Length zero distinguishes a present empty value. |
| −1 | Invalid bytes, request framing, syntax or name length. |
| −2 | The complete document is valid and the requested section/key assignment is absent. |
| −3 | The selected value exceeds the destination capacity. Byte selection applies the same capacity check. |
| −4 | Invalid length, capacity, pointer or field. A field beyond a successful value's end also gives −4. A null input with length zero has invalid framing and gives −1. |

## Consumer calls

| Consumer | Call |
| --- | --- |
| C | `cl_ini_lookup(src, n, out, cap)` or `cl_ini_field(src, n, cap, field)` |
| ACK Pascal | `clinifield(src, n, cap, field, result)` with a packed `clinidata` byte block |
| ACK Modula-2 | `CrispINI.clinifield(src, n, cap, field, result)` |
| ACK BASIC | `CALL clbini(A%(0),N%,C%,F%,R%)` with the request bytes in integer elements |
| Cowgol | `ClIniField(&src[0], n, cap, field)` |
| CrispBASIC | Stage bytes with `FNcliniput(index,byte)`, then call `FNclinifield(cap,field)`. |
| CrispLogo | Stage bytes with `cliniput index byte`, then call `clinifield cap field`. |
| Brickwright JavaScript | `crispLib.iniLookup("[ui]\ncolor = blue\n", "ui", "color", 4)` returns `"blue"`. |
| Brickwright Python | `crisplib.ini_lookup("[ui]\ncolor = blue\n", "ui", "color", 4)` returns `"blue"`. |

The staging interfaces take consecutive byte indices starting at zero. Writing index zero begins a new request. An invalid or out-of-order write requires a restart at zero. In the two Brickwright consoles the optional capacity defaults to 127, the first argument is the document, and the wrapper adds section and key framing. A valid string result can be empty. A lookup failure returns its negative integer status.

## Footprint and replay

The C provider declares a 128-byte line array and a 33-byte section array. The extra section byte lets the handler reject upstream truncation. Upstream also declares a 16-byte discard buffer, and the wrapper keeps the query pointers, lengths and selected span. The total stack also includes call frames and compiler temporaries. The provider uses zero heap allocation, has no mutable static parser state and reads only the supplied memory. The staged frontends separately retain 127 request bytes. The ACK BASIC adapter packs its caller's integer elements into an additional local 127-byte array. Application startup and compiler-created stack frames vary by route.

Run `python3 tools/test-ini-core.py` to check the release-file inventory, reverse the portability patch, run strict C89/C99/C11 fixtures, check the freestanding object for external dependencies and exercise independently constructed documents, errors and guarded output buffers. The [shared vectors](../tests/vectors/ini-lookup.tsv) use hex-encoded request bytes so that CRLF, embedded NUL and non-ASCII cases remain unambiguous. [C test](../tests/ini-c/check.c) · [Seven-module C application](../tests/ini-c/combined.c)

[BASIC and Logo installation and browser builds](ini-basic-logo.md) · [ACK and Cowgol call examples, linked images and measured stack](ini-ack-cowgol.md) · [Brickwright console examples and Wasm size](brickwright.md#look-up-an-ini-setting)
