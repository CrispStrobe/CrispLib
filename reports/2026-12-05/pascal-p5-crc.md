# CRC-16 on the 32-bit Pascal-P5 interpreter

The standalone Pascal provider computes CRC-16/CCITT-FALSE on Pascal-P5 using the same type declaration and checksum routines as the ACK example. The P5 caller uses a fixed nine-character input and copies its bytes into the library’s 16-byte buffer. The ACK caller requires a conformant array parameter. Compiling that caller unchanged with P5 reports errors at line 50 of the composed source.

| Edited text | Guest stdout | P-code bytes | SHA-256 of P-code |
| --- | ---: | ---: | --- |
| `123456789` | `10673` | 5,290 | `24baa54939cc5d57344510938fa91718699ed28ab0781fbe3138607580050367` |
| `123456788` | `14736` | 5,290 | `ab0e6451db09a6e03adfe606cb2b6e154d28d18e3e0371a292e5fce141fa9ca3` |

An offline Chromium 145.0.7632.6 worker independently compiled and ran both edits. With the local server closed and network access disabled, guest stdout and the complete P-code SHA-256 matched the native results above. The browser used the full ACK EM interpreter from its released Wasm package. [Brickwright worker replay](https://github.com/CrispStrobe/brickwright/blob/c8e0f4e99add23b5304ace893c83b23d8a6436ad/services/pascal-variants/p5/verify-browser.mjs)

The native and offline Chromium 151.0.7922.34 replays each compiled a second program from all seven published vectors. Each row calls both the byte and bounded-block entry points and checks their status. The all-bytes row processes the sequence from 0 through 255 in 16-byte blocks. The empty row makes an explicit zero-length block call and checks its seed. All 14 checks matched on each host. Each compiler produced the same 28,392 bytes of P-code with SHA-256 `b3e6bf1686c8676849febc5f887bdc27d34e9b0b9cddd598e0fa454a28e628a1`. The offline corpus replay allowed up to three minutes per compilation and execution stage. The receipt records the checksum and both results for each row in fixture order. [Canonical vectors](../../tests/vectors/crc16.tsv) · [Native execution receipt](pascal-p5-crc.json)

Pascal-P5 supplies both the source compiler and the P-code interpreter. They run as EM44 programs under the full ACK interpreter. This qualification covers the standalone source provider with 32-bit P5 integer semantics. It has no C ABI dependency. The exported source is 2,900 bytes, including the MIT notice and both library fragments. [Editable template](../../pascal/examples/crc16-p5.p.in) · [Library routines](../../pascal/core/crc16.p.inc)

## Reproduce the result

Start from this CrispLib revision. Build the P5 images with the Brickwright recipe and the matching ACK SDK. The replay writes both edited inputs, the complete vector program, and the native output and P-code hash for each of the three browser comparisons. [Brickwright build recipe](https://github.com/CrispStrobe/brickwright/blob/c8b51e52eee6074e6fc9a638b1c98cdcc498e8e1/services/pascal-variants/p5/build.py) · [Pinned P5 sources](https://github.com/samiam95124/Pascal-P5/tree/f730c1c03de861dfcf1a88c7b320268c3a456bcc)

```sh
python3 tools/build-p5-crc.py checksum.pas
python3 "$P5_TOOLS/build.py" --source "$P5_SOURCE" --ackdir "$ACKDIR" --out "$P5_IMAGES"
python3 tests/pascal/test-p5-crc.py --p5-tools "$P5_TOOLS" --ackdir "$ACKDIR" \
  --images "$P5_IMAGES" --browser-cases crc-browser.json > crc-native.json
cmp crc-native.json reports/2026-12-05/pascal-p5-crc.json
```

`P5_TOOLS` points to Brickwright’s `services/pascal-variants/p5`. `P5_SOURCE` is the Pascal-P5 checkout. `ACKDIR` contains the native ACK SDK at `734ac2999c30323dda7d699130ee4fa4abbd3ff5` and `P5_IMAGES` is the build output directory. For direct execution, run the following from a working directory containing the exported `checksum.pas`. Edit the final digit and rerun both commands.

```sh
"$ACKDIR/lib/ack/em_int" "$P5_IMAGES/pcom.em" checksum.pas program.p5
"$ACKDIR/lib/ack/em_int" "$P5_IMAGES/pint.em" program.p5 aux.out
```
