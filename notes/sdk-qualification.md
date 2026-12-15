# SDK qualification

The [work plan](../PLAN.md) lists open changes. [History](../HISTORY.md) links to the receipts for previous revisions.

## Portable library evidence

Run these checks from the repository root before producing new receipts.

```sh
python3 tools/generate-ack-bindings.py --check
python3 tools/check-catalog.py
python3 tests/catalog/test-coverage.py
```

Generate combined execution records for the exact revision under test using the affected [workflow commands](../.github/workflows). Validate them with `python3 tools/check-catalog.py --require-all --evidence PATH`. Use the [CRC-16 input manifest](../abi/qualification/crisp.crc16.json) when adding fingerprints to another module.

Ship a bounded public contract, independent vectors, a callable fixture and a composed program for each of the nine consumers. Record invalid-input behavior, missing-provider diagnostics, effective limits and target costs. Record the compiler and runner revisions and the matching CI results. Report stack high-water marks separately for the baseline, direct C caller and adapter.

CrispLib owns the portable C89 and standalone Pascal providers, binding generation and packages. Compiler changes and installed runtime changes live in their respective projects. Freeze external source revisions, record per-file licenses and linked dependencies, and include hashes and notices for distributed code, runtimes and assets. [Admission records](../licenses/README.md)

## Pascal packages

Run `python3 tools/pascal_routes.py` to validate the [route catalog](../abi/pascal-routes.json). A route records the module ABI, dialect, provider, target and runner together with compiler and image identities and an execution receipt.

The [relocated package test](../tests/pascal/test-em44-package.py) exercises standalone and linked EM44. The CRC runs return `10673` for `123456789` and `14736` when the final digit is changed to `8`. [Standalone qualification](../reports/2026-12-05/pascal-em44-package.md) · [Linked C89 qualification](../reports/2026-12-05/pascal-em44-c89-package.md) · [P5 qualification](../reports/2026-12-05/pascal-p5-crc.md)

The supplier stack was built in CrispLib [#13](https://github.com/CrispStrobe/CrispLib/pull/13), [#14](https://github.com/CrispStrobe/CrispLib/pull/14), [#15](https://github.com/CrispStrobe/CrispLib/pull/15) and [#16](https://github.com/CrispStrobe/CrispLib/pull/16). Coordinate a release replay with the [ACK producer plan](https://github.com/CrispStrobe/ack/blob/main/PLAN.md#ack-pascal-deliverables-for-brickwright) and [Brickwright consumer plan](https://github.com/CrispStrobe/brickwright/blob/main/PLAN.md#pascal-variants-in-the-code-tab).
