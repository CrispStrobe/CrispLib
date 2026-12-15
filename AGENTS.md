# Working on CrispLib

## Scope and status

- Read [PLAN.md](PLAN.md) before choosing a slice. Use [HISTORY.md](HISTORY.md)
  and [reports/](reports/) for completed work and execution evidence. Check
  the current branch and working tree and preserve changes already present.
- CrispLib owns portable providers, public headers, language bindings, module
  descriptors, packages, and standalone Pascal sources. Compiler and runtime
  changes belong in their supplier repositories. Brickwright owns the editor,
  installed runtime, and Circuit integration.
- Keep a reader's first steps in [README.md](README.md). Put API contracts and
  examples in [docs/](docs/), open work in the plan, and build matrices, pins,
  measurements, and replay receipts in reports. Keep one reviewable slice per
  pull request and record dependencies on supplier or companion changes.
- For parallel work, give each agent a distinct slice and list the files it
  owns. Coordinate changes to the shared catalog, workflows, and README before
  editing them. Review, integrate, and rerun checks on the combined tree.

## Providers and ABI

- Write the portable C provider in strict, freestanding C89. Follow
  [include/crisp/types.h](include/crisp/types.h) for octets, exact 16-bit
  words, lengths, and statuses. Check promotions and length arithmetic on
  16-bit targets as well as native hosts. Name any additional type or
  runtime requirement in the contract.
- Prefer caller-owned buffers and explicit capacities and state. Specify
  empty inputs, errors, aliasing, and failure effects on output. Match the
  contract of related modules where the underlying operation permits it.
- Publish provider declarations under [include/crisp/](include/crisp/), C
  implementations under [c/core/](c/core/), and standalone Pascal
  implementations under [pascal/](pascal/) where applicable. Keep ABI
  metadata under [abi/](abi/) and use existing generators for generated
  bindings or documentation.
- A complete portable module has callable and composed fixtures for the
  nine consumers described in the plan. Track unfinished consumers
  explicitly. A passing host replay proves the host route only. Keep
  unqualified providers out of SDK and installed-runtime claims.

## External sources

- Decide whether each dependency is a shipped provider, an external test
  oracle, or a reference. Pin its revision and review the exact files and
  dependencies before copying or linking them. Check file-level terms
  alongside the project's license and notices.
- For shipped code, record pristine and shipped hashes, retained notices,
  local modifications, and the distribution inventory. Follow the
  existing [license inventory](licenses/README.md) and vendor records.
  Keep copyleft and non-commercial dependencies out of distributed packages
  under the plan's admission policy.
- Derive expected results from standards, reference implementations, or
  independent measurements. Verify identity before attributing output
  from an external implementation to a pinned revision.

## Verification

Run the checks for the files and target routes changed. These commands
cover the usual catalog and generated-binding baseline.

```sh
python3 tools/generate-ack-bindings.py --check
python3 tools/check-catalog.py
python3 tests/catalog/test-coverage.py
```

- Find the consumer commands in [.github/workflows/](.github/workflows/) and
  module scripts in [tools/](tools/). Use independent vectors plus boundary
  tests for the specified error contract. For ABI and size claims, compile
  and execute on the named target, and record the compiler, runtime, image
  size, and relevant memory limits. Validate complete catalog evidence with
  `tools/check-catalog.py --require-all --evidence PATH`.
- Check packages from a clean, relocated directory. Verify notices and
  contents and exercise the documented offline command where applicable.
  Recheck exact merge candidates before treating CI evidence as current.
- For Circuit changes, start from the device and board guides under
  [docs/](docs/). Record the part variant, provider, board pin map, wiring,
  and compiled caller. Distinguish a host-only test, a wired simulation,
  native firmware running in a simulator, and a physical board measurement.
- Use the machine's configured compiler caches and shared Chromium. For
  browser replays use the Playwright paths supplied by the environment and
  check the shared store before attempting any install. Preserve shared
  browser and compiler caches during cleanup.

## ELEGOO Uno R3 starter kit

- Use the exact kit and variant in the [inventory](docs/elegoo-uno-starter-kit.md).
  The kit uses DS1307, a directly wired LCD1602A and internal AVR EEPROM.
  Check the markings where a kit version can ship different hardware.
- For each device slice, add or update the public C provider and the named
  bindings it uses. Publish complete C, CrispBASIC, CrispLogo and ACK Pascal
  programs with the device's pin map, limits, statuses, build commands and
  expected observations. Distinguish ACK C running as an EM image from
  ACK C lowered through EM to native AVR. Use the existing adapter and build
  scripts where applicable. Add Python or Arduino examples for their own
  hardware routes. Track unsupported routes in the kit guide and plan.
- Start at [native Uno builds](docs/uno-kit-native.md) and
  [kit wiring and examples](examples/circuit/elegoo-uno-kit/README.md).
  Record exact frontend revisions, startup/runtime, clock, board profile and
  provider. Use the 16 MHz Uno and ATmega328P classic Nano profiles where
  the pin map applies. Verify UART receipts and pin, bus or device behavior,
  including boundary cases. A GPIO trace verifies the signals it captures.
  Record physical observations separately.
- Rebuild the installable library with `python3 tools/package-arduino.py
  OUTPUT.zip` and check its contents and relative documentation links.
  Build example sketches from the extracted ZIP when Arduino files change.
  Keep exact qualification and build history in
  [notes/circuit-qualification.md](notes/circuit-qualification.md).
- Reuse the installed or previously built ACK tools and matching startup
  sources. The kit only needs the selected EM/AVR routes. If a necessary
  tool is missing, use a targeted supplier build or record the unavailable
  route along with the exact dependency.
