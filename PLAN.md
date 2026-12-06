# CrispLib work plan

CrispLib owns the portable C89 and standalone classical Pascal providers, their bindings and SDK packages. Compiler changes belong in the language repositories. Brickwright owns the installed editor and simulator. [Completed work and execution reports](HISTORY.md)

## Start here

**CLIB06/16 — CRC-16 qualification inputs.** The nine-consumer inventory and stale-receipt regression are implemented in `work/crc16-qualification-inputs`. Require fresh passing CI on that revision before closing. Next, repeat for [search](abi/modules/search.json) and [sort](abi/modules/sort.json) in separate increments.

From the repository root, check the starting revision before editing. The second command validates catalog metadata. Run the affected [workflow commands](.github/workflows) to produce fresh evidence, then validate it with `--require-all --evidence PATH` (combined records from the same revision). Historical reports are evidence for their original revision, not this one.

```sh
python3 tools/generate-ack-bindings.py --check
python3 tools/check-catalog.py
python3 tests/catalog/test-coverage.py
```

## Work already in review

| Continue the existing work | Next action |
| --- | --- |
| [Five-module PR #12](https://github.com/CrispStrobe/CrispLib/pull/12): CRC-8, Gregorian month length, GCD, hex encoder and population count, folded from #12, #17, #18, #20 and #21 | Rebuild the Brickwright worker once from this revision and fold the matching Brickwright and frontend PRs onto it. Rerun CI on the revisions that will merge. |
| [Base64 decoder pin repair](https://github.com/CrispStrobe/CrispLib/pull/19) | Replay the installed Logo decoder at the corrected immutable pin and record the result on the existing draft. |
| [Integer square root #23](https://github.com/CrispStrobe/CrispLib/pull/23), [Gregorian validation #24](https://github.com/CrispStrobe/CrispLib/pull/24), [ceiling division #25](https://github.com/CrispStrobe/CrispLib/pull/25) | Reconcile the supplier and linked frontend PRs. Replay each changed pin and refresh the catalog evidence before merging. |
| [Packed BCD #27](https://github.com/CrispStrobe/CrispLib/pull/27) | Rebuild and replay the integrated worker across both offline consoles. The individual frontend qualifications are recorded at their original pins. [Packed BCD report](reports/2026-12-05/bcd_decode.md) |

## Next deliverables

| Task | Finish when |
| --- | --- |
| **Package the hex codecs offline** (CLIB02/03/13/15). After the encoder in #12 lands, package both C providers, headers, Pascal sources, descriptors and notices. | Two clean builds produce identical contents. From a relocated unpacked SDK, C and Pascal each encode two bytes and decode them back. Removing a provider or changing a file yields a diagnostic naming the affected input. |
| **Measure adapter workspace** (CLIB05/08/16). Start with the INI binding on EM22 and CP/M-80. After GCD in #12 lands, measure GCD and its division helper on zero and a longest remainder chain. | Record stack high-water marks for the baseline, direct C caller and language adapter separately. Report static workspace, exact capacity and the first rejected input. [Existing stack probes](tools/measure-ini-stack.py) |
| **Verify signed comparison on 8080** (CLIB04/12). Run the [sort reproducer](docs/sort-ack-cowgol.md#executed-coverage) in ACK with −32768 and 32767 in both orders. | Branches and stored Boolean results agree on the 8080 runner. Rerun the CrispLib sort and search fixtures before retiring the sign guard. |
| **Finish Gregorian date validation** (CLIB02/03/05). Continue #24, do not implement a duplicate. | All nine callers agree on month ends, leap-century boundaries and invalid year, month and day values. |

## Pascal variant SDK for Brickwright

The standalone EM44 CRC-16 package supplies the provider source, symbol declarations and an editable example for ACK Pascal. Its package test compares two independent builds, runs the original and edited examples on native and Wasm-hosted EM44, and checks compiler diagnostics against the original source lines. [Package qualification](reports/2026-12-05/pascal-em44-package.md) The C89 package adds the linked provider, declarations, headers, vectors and an ACK compiler request. Its offline Chromium replay compares the original and edited programs with native ACK. [C89 qualification](reports/2026-12-05/pascal-em44-c89-package.md)

Follow the existing stack in order. [#13](https://github.com/CrispStrobe/CrispLib/pull/13) supplies standalone EM44 CRC and [#14](https://github.com/CrispStrobe/CrispLib/pull/14) adds C89. The [route catalog #15](https://github.com/CrispStrobe/CrispLib/pull/15) and [P5 #16](https://github.com/CrispStrobe/CrispLib/pull/16) both build on #14. Coordinate with the [ACK producer plan](https://github.com/CrispStrobe/ack/blob/main/PLAN.md#ack-pascal-deliverables-for-brickwright) and [Brickwright Code-tab plan](https://github.com/CrispStrobe/brickwright/blob/main/PLAN.md#pascal-variants-in-the-code-tab).

| Task | Finish when |
| --- | --- |
| **CLIB-PAS-01** Extend the qualified route catalog to another Pascal engine or model. | Add its descriptor, supplier execution receipt and exact image identity. Validate the package and reject the closest incompatible route. Preserve the nine-consumer catalog. |
| **CLIB-PAS-02** Extend both CRC packages to EM22. | A relocated sample prints `10673` for `123456789` on native and Wasm-hosted EM22. Missing providers, wrong-model objects and oversized buffers each trigger the expected diagnostic. |
| **CLIB-PAS-03** Integrate P5 from #16, then qualify one Pascual CRC program. | Record the emitted C dialect, runtime and executed checksum for Pascual, or the smallest failing source and diagnostic. Qualify P6/Pascaline and retro engines individually. |
| **CLIB-PAS-04** Assemble a release manifest for each qualified package. | A clean offline install verifies hashes, notices, sizes and source maps. Corrupting a member fails verification. |
| **CLIB-PAS-05** Replay the installed Pascal lesson after Brickwright pins the published provider-capable ACK package. | In disconnected Chromium, run `123456789`, edit the final digit to `8`, save the project and reopen in fresh storage. Require `10673` then `14736`, with the selected dialect and provider preserved. |

Run `python3 tools/pascal_routes.py` to validate the [route catalog](abi/pascal-routes.json) for the standalone and C89 EM44 providers. Each entry binds the module ABI, dialect, provider, target and runner to compiler and image identities and an execution receipt. The [relocated package test](tests/pascal/test-em44-package.py) verifies both native images and checks that editing the caller changes the checksum from 10673 to 14736. The [Pascal-P5 qualification](https://github.com/CrispStrobe/CrispLib/pull/16) supplies a candidate for the next catalog entry once its caller, P-code and P-machine identities are recorded together.

## Later work, one PR per slice

- **ABI and generated bindings (CLIB01/04/06/18).** Describe EM22, EM44 and a native host in machine-readable profiles. Generate one public declaration and its API documentation from the schema. Verify widths, argument passing and a rejected model mismatch with actual compilers.
- **Pascal modules and C99 (CLIB10/12).** Start with one source-mapped Pascal import and a duplicate or cyclic import test. For C99, take one feature needed by an admitted provider, add its smallest failing program to ACK and rerun strict C89.
- **New providers (CLIB09/11/15).** Audit one C or Pascal candidate slice, such as a PicoMath routine. Record per-file provenance, linked dependencies and resource limits. Admit it only after independent vectors run on a named target and its distribution includes the required notices.
- **Hardware and simulation (CLIB07/08).** Start with one GPIO pin and a timed transition. Compare a deterministic Brickwright trace with a named board or emulator and test the unavailable-pin result. Qualify UART, then additional 6502, AVR or STC targets separately.
- **Release inventory (CLIB13/15).** Generate a software bill of materials from one assembled SDK, including compiler-injected startup code, runtime libraries, examples and assets. Check every distributed file against its hash and notice. A missing or unreviewed entry must fail packaging.
- **Installation and debugging (CLIB13/14/16/17).** Start with one packaged module. Install from a local cache, show only compatible providers, step into and out of its source, stop, edit and rerun offline. Record the target, runtime and package revision.

## Definition of done for a portable module

Ship a bounded public contract, independent vectors, a callable fixture and a composed program for each of the nine consumers. Test invalid input and a missing provider where linking applies. Record target costs, exact frontend revisions and passing CI. Ship MIT, BSD, Apache-2.0 or other reviewed permissive sources, runtimes and assets. Keep copyleft and non-commercial dependencies out of distributed packages. Include hashes and notices in the distribution inventory. [Admission records](licenses/README.md)

When work lands, move its result and evidence link to [HISTORY.md](HISTORY.md). When reconciling an older PR, carry forward its outstanding tasks here and its completed measurements there.
