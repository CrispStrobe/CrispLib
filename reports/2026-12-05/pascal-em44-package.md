# Standalone Pascal CRC package for ACK EM44

The package expands CrispLib's two Pascal routines into an editable, self-contained `checksum.p`.
It includes the MIT license, original member files, the route and a map covering every output
line. The [route](../../abi/pascal/crc16-em44.json) selects `crisp.crc16`, ABI major 1,
`ack`, `standalone-pascal` and full EM44. This example's conformant array parameter
requires a feature beyond the fixed array used inside the P0 library procedures.

## Reproduce

Run these commands from the CrispLib root with Python 3.9+, Node and the pinned
ACK SDK installed. `ACKDIR` contains `bin/ack` and `lib/ack/em_int`. The directory
`CRISP_EM_PACKAGE` contains Brickwright's Wasm-hosted `em.mjs` runner.

```sh
python3 tools/build-pascal-crc.py crc16-em44.zip
python3 tools/build-pascal-crc.py --verify crc16-em44.zip
python3 tests/pascal/test-em44-package.py --ack "$ACKDIR" --em-package "$CRISP_EM_PACKAGE"
```

Move `crc16-em44.zip` to any directory and unzip it. From inside that directory:

```sh
"$ACKDIR/bin/ack" -mem44 -.p -o checksum.out checksum.p
"$ACKDIR/lib/ack/em_int" checksum.out
```

The compiler reported the unused block procedure because the editable example calls
the byte-step procedure. Both the native ACK interpreter and the Wasm-hosted full EM
interpreter exited successfully and printed exactly `10673\n`. Changing the input
from `123456789` to `123456788` produced `14736\n` on both. Each execution had
empty stderr. The table below uses the type declaration generated on
[CrispLib main at 505ecb6](https://github.com/CrispStrobe/CrispLib/commit/505ecb6803dff500fe5f908851c3946592f7439c).
The [first package](https://github.com/CrispStrobe/CrispLib/tree/964aa570a409224e462f99c8a6d04af8251daaf9)
was 4,658 bytes and supplied the original example on [Brickwright #2318](https://github.com/CrispStrobe/brickwright/pull/2318).
The generated declaration adds a provenance comment. The linked image is byte-identical across the two source revisions.

| Measured item | Bytes | SHA-256 |
| --- | ---: | --- |
| ZIP with original inputs, map and composed source | 4,725 | `d3a58633abc8dd4ed989a812daea15fca85fdabdad652741ed49dacd9682c687` |
| Uncompressed ZIP members in total | 8,005 | See the route for individual input hashes |
| Editable checksum.p | 2,912 | `b68d13820a3f9cdece1d81da42c7fe90ec6d5fbf7022ba005d163b86bec04666` |
| Source map | 1,008 | Generated with one-based inclusive spans |
| Linked EM44 checksum.out | 3,661 | `31b1f59bb251b6aecdc9d23ee2448edf927184f3ab071b7d6e009d6d1b6699ba` |

The two isolated package builds used Python 3.12.16 and zlib 1.3.2 and matched byte-for-byte.
The Wasm runner used Node 24.22.3.
ZIP compression can differ across zlib versions. Stack, heap and whole-runtime download
cost are unmeasured for this example.

In the reported local replay the native SDK was Linux x86-64 from ACK
`734ac2999c30323dda7d699130ee4fa4abbd3ff5`. The refreshed replay used the Wasm package from that same ACK revision.
Its `stage-em-int.wasm` SHA-256 was `0276f4402a0ea45c859d2a87f31d2ae9fd364aa3edba29eddf63b0244dc645ab`.
The ongoing ACK workflow uses its own pinned runner checkout and checks both transcripts.

The test compiles after removing the source tree used for the build. It also damages
the expanded byte routine at line 19. ACK reports that line, which the map resolves
to `pascal/core/crc16.p.inc` line 12. All spans belong to the original composed source
digest. Edits that insert or remove lines require a refreshed map or use the authored
editor line directly. Further tests reject a stale source hash, changed package member,
unknown schema, foreign ABI and incorrect provider. Failed rebuilds preserve the last
good ZIP. The [existing CRC suite](../../docs/ack-crc16.md) retains independent vector,
guard-word and C-backed qualification.
