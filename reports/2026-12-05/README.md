# CRC-16 execution record, 5 December 2026

Each line of [crc16.jsonl](crc16.jsonl) came from a successful replay. It
records the module and consumer identifiers and the SHA-256 hashes of the C
source, language fixture and replay script. Replays produce fresh records in
CI. This saved record allows the tested files to be compared with the
[original CRC-only checkpoint](https://github.com/CrispStrobe/CrispLib/tree/c03201e277c928d2aeacae783d93d0fd65563777). Run the following at that revision.

```sh
python3 tools/check-catalog.py --evidence reports/2026-12-05/crc16.jsonl --require-all
```

| Executed scope | Result |
| --- | --- |
| Clang C89, C99 and C11 on Linux x86-64 | All three native programs passed. The C89 library passed the independent oracle, all 65,536 incoming states, every split of the shared vectors and invalid-pointer controls. |
| ACK C, standalone Pascal, C-backed Pascal, Modula-2 and ACK BASIC | All five programs passed on full EM22/EM44, on the Wasm-hosted versions of each runner, on i386 and in CP/M-80 and DOS-8086 emulation. The 35 results were reproduced with ACK rebuilt from pinned source. |
| Cowgol | Nine executions passed using Cgen or direct EM. The omitted-provider link failed on every route. |
| CrispBASIC and CrispLogo | Nine routes per language passed the shared vectors. Seventeen used the C provider. The restricted BBC BASIC browser interpreter used the BASIC source implementation. Separate error tests exercised argument types, evaluation order and range errors. |
| Brickwright console | Two fresh JavaScript workers and two fresh Skulpt workers passed offline in Chromium 151.0.7922.34. The integrated worker module matched a rebuild from the qualified compiler and sources byte-for-byte. |

Frontend revisions, build flags, example programs and diagnostic details
are in the [ACK](../../docs/ack-crc16.md), [Cowgol](../../docs/cowgol.md),
[BASIC/Logo](../../docs/basic-logo.md) and [Brickwright](../../docs/brickwright.md)
guides. The [C API guide](../../docs/crc16.md) records the host size delta.
