# Standalone Pascal-P5 population count

On 5 December 2026, the 32-bit Pascal-P5 1.4 compiler and interpreter ran the
standalone Pascal provider on native ACK EM44 and in disconnected Chromium
151.0.7922.34. Each host compiled the caller source and executed the resulting
P-code. The browser verifier checked output, P-code length and SHA-256 against
the native run for all three programs.

| Caller | Output on both hosts | P-code bytes | P-code SHA-256 |
| --- | --- | ---: | --- |
| All 19 rows of the [shared table](../../tests/vectors/popcount16.tsv) | All expected counts and invalid-argument results | 4,323 | `df875493f92a7cb8cfc4a8c3a86344f8113257c44bb3da68659dd39e0f8645c5` |
| `clpopcount16(41,177)` | `7` | 1,283 | `9ccd2d27b45fadc8ea46aa0ee7b43ef1bdca4fdb4e7e2a8b2d7eec944a8cc762` |
| Change the low octet to `176` | `6` | 1,283 | `2fde761657570135ee87f68839bde04c47d4f0eccbb756b636919a493eb3334b` |

The [supplier replay](../../tools/test-popcount16-p5.py) reads the production
Pascal source directly, checks the hashes of the two compiler images and
feeds the three cases into Brickwright's existing offline worker verifier.
That verifier closed its HTTP server, set the browser offline and opened a
fresh page before running these cases. The three compilations and executions
used six fresh ACK workers.

Use the [pinned Brickwright P5 tools and build instructions](https://github.com/CrispStrobe/brickwright/tree/c5ab3e276673a3dd2cf96f874de5ff9983777778/services/pascal-variants/p5)
to prepare the EM44 images, native ACK SDK, native reference JSON and ACK Wasm
runtime. Then run from the CrispLib checkout:

```sh
python3 tools/test-popcount16-p5.py --p5-tools "$P5TOOLS" --images "$P5IMAGES" \
  --ackdir "$ACKDIR" --browser-cases "$TMPDIR/popcount16-p5.json"
node "$P5TOOLS/verify-browser.mjs" "$P5IMAGES" "$ACKWASM" \
  "$P5_NATIVE_REFERENCE" "$TMPDIR/popcount16-p5.json"
```
