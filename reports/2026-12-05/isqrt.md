# Integer square root qualification, 5 December 2026

All nine catalog consumers ran the new module on the proposed revisions below. The [catalog snapshot](isqrt-sixteen-modules.jsonl) contains 144 distinct module–consumer pairs covering 16 modules. Of these, 77 records came from runs for this integration, including all nine square-root records. The other 67 came from earlier executions whose recorded files and hashes still match this tree. The snapshot captures local execution. GitHub Actions reports the hosted results separately on each PR.

| Caller | Executed checks |
| --- | --- |
| C89 | The host provider matched Python's `math.isqrt` or the invalid sentinel for every signed 16-bit input and five wider invalid integers. It passed the 45 shared vectors and a program that takes the square root of PRNG output. |
| Pascal | The standalone algorithm and the C-backed call matched a successive-square oracle over all 32,768 valid inputs on both EM22 and EM44. The shared vector programs ran on native EM22/44, Wasm-hosted EM22/44, Linux i386, CP/M-80 and DOS 8086. The standalone, mixed and C-backed composition programs passed on all seven routes. |
| ACK Modula-2 and BASIC | Both ran the vectors and a multi-module application on all seven routes. BASIC tested an aliased input/output variable and a wide value on 32-bit hosts. Omitting the C provider on EM22 and CP/M named the missing symbol. |
| Cowgol | The scalar and composed PRNG examples passed on native Cgen, application Wasm, native EM22/44, Wasm-hosted EM22/44, Linux i386, CP/M and DOS. The runner also required the missing-provider diagnostic. |
| CrispBASIC | The vectors ran through native BBCSDL, both C compiler profiles, WASI, EM22/44, Linux i386, CP/M-80 and the staged Chromium interpreter. The composed program recovered lengths 12 and 18 from their squares and computed their GCD of 6. |
| CrispLogo | The interpreter, both C compiler profiles, WASI, EM22/44, Linux i386, CP/M-80 and the packaged Chromium interpreter passed. Feeding the root of 32,767 to the two CRC-16 reporters gave bytes 22 and 142. |
| Brickwright JavaScript and Python | In disconnected Chromium 151, the installed SDK and the freshly built supplier SDK each passed 64 fresh worker sessions. Each suite ran 16 modules in two languages twice. Both consoles computed `isqrt(crc16("123456789")) = 103` from checksum 10,673. The new Wasm image occupies 290 bytes and has zero imports. All 15 earlier Wasm providers remained byte-identical. |

## Installed revisions

| Repository | Revision used by supplier CI |
| --- | --- |
| CrispBASIC | [60ec96b9](https://github.com/CrispStrobe/crispbasic/commit/60ec96b91a32f59d8680f313c05d1315bd9a6e13) · [PR #116](https://github.com/CrispStrobe/crispbasic/pull/116) |
| CrispLogo | [18e2c187](https://github.com/CrispStrobe/CrispLogo/commit/18e2c18702803fcb6db642e34de43a2501673fab) · [PR #72](https://github.com/CrispStrobe/CrispLogo/pull/72) |
| Brickwright | [a75b0bf5](https://github.com/CrispStrobe/brickwright/commit/a75b0bf5010eaecf9135e08965342f403f85076b) · [PR #2375](https://github.com/CrispStrobe/brickwright/pull/2375) |

## Direct C caller on small targets

The size probe executed baseline, unused-archive and called-archive binaries. On every route the unused archive produced a byte-identical application. A separate whole-application stack probe exercised zero, an invalid input and roots near the upper boundary. EM values are the smallest passing interpreter stack settings. CP/M values are the deepest observed application stack use from the 8080 emulator trace.

| Target | Baseline image | Called image | Image growth | Baseline → called stack |
| --- | ---: | ---: | ---: | ---: |
| EM22, native and Wasm-hosted | 1,707 B | 1,805 B | 98 B | 55 → 65 B on native EM |
| EM44, native and Wasm-hosted | 1,967 B | 2,067 B | 100 B | 99 → 119 B on native EM |
| Linux i386 | 4,014 B | 4,180 B | 166 B | — |
| CP/M-80 | 5,674 B | 5,868 B | 194 B | 20 → 36 B |
| DOS 8086 | 3,108 B | 3,226 B | 118 B | — |

## Pascal-P5

Pascal-P5 1.4 compiled the standalone source with both a native ACK EM44 host and a disconnected Chromium host. Both compiled and executed the 45 shared vectors plus two wide invalid inputs. Changing the caller's input by one at the top square changed its output from 180 to 181. Each program's native and browser P-code SHA-256 matched.

| Caller | P-code bytes | SHA-256 |
| --- | ---: | --- |
| Vector table and wide inputs | 8,657 | `24dc60d20ec7021431cbc7047a81c3282e235b45879ad99af1129e06425243d4` |
| Input 32,760 | 1,292 | `6dfc5ddf3ce644a5523827f71aba7f752de5df7e9898bfa32640efdec478f6d7` |
| Input 32,761 | 1,292 | `f88a66757f2049b9ecf8ec0a59769b7e6d4f0147e48572ca71452f17cf8c3e6f` |

## Reproduce

Run the first two commands from the repository root. The catalog check validates the archived records against the checkout. The [ACK](../../.github/workflows/ack.yml), [Cowgol](../../.github/workflows/cowgol.yml), [BASIC/Logo](../../.github/workflows/basic-logo.yml) and [worker](../../.github/workflows/crc16.yml) workflows contain the build and execution commands for fresh results.

```sh
python3 tools/test-isqrt-core.py
source=$(mktemp -d)
git archive c597bea8 | tar -xf - -C "$source"
(cd "$source" && python3 tools/check-catalog.py --require-all --evidence reports/2026-12-05/isqrt-sixteen-modules.jsonl)
```

Use the [pinned P5 tools and image build](https://github.com/CrispStrobe/brickwright/tree/c5ab3e276673a3dd2cf96f874de5ff9983777778/services/pascal-variants/p5) to prepare the P5 images, ACK SDK, browser runtime and native reference. Then run the same sources on both hosts.

```sh
python3 tools/test-isqrt-p5.py --p5-tools "$P5TOOLS" --images "$P5IMAGES" \
  --ackdir "$ACKDIR" --browser-cases "$TMPDIR/isqrt-p5.json"
node "$P5TOOLS/verify-browser.mjs" "$P5IMAGES" "$ACKWASM" \
  "$P5_NATIVE_REFERENCE" "$TMPDIR/isqrt-p5.json"
```
