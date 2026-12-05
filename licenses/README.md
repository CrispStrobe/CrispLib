# Third-party source inventory

| Component | Admitted upstream files | Origin and terms | Shipped uses |
| --- | --- | --- | --- |
| jsmn | `jsmn.h`, `LICENSE` | Serge Zaitsev, MIT. The original file notice and the separate upstream license are preserved verbatim. | Bounded JSON tokenization in the C provider and linked consumers, including the freestanding Wasm worker module. |

The [SPDX 2.3 bill of materials](jsmn.spdx.json) identifies the shipped provider files, licenses and checksums. The [admission record](../vendor/jsmn/provenance.json) pins the exact revision, the pristine and shipped SHA-256 digests and one portability edit. The [upstream tree](https://github.com/zserge/jsmn/tree/25647e692c7906b96ffd2b05ca54c097948e879c) supplies the provenance. Examples, build scripts, tests, package metadata and the upstream README are outside the admitted inventory. CrispLib authored the wrapper, fixtures and replay. The header casts the bounded unsigned token index to signed `int` before subtracting one. This gives the parser its intended −1 sentinel for an empty token array on checked ACK Pascal runtimes. The host replay reverses the edit and verifies the pristine upstream digest.

The admitted header uses the standard definition of `size_t` and `NULL` from `<stddef.h>`. It uses indexed reads and writes on the caller's buffer and token array. It makes no allocator, file, locale, character classification, operating system or dynamic library calls. CrispLib compiles the entry points with internal linkage and selects strict tokenization with the default parentless record layout. The host replay checks the inventory, checks the freestanding object's external references, and exercises the configured behavior. Each application still uses its own target startup and language runtime.

When redistributing programs containing this provider, include the full [upstream license](../vendor/jsmn/LICENSE) alongside CrispLib's [license](../LICENSE). The Brickwright worker SDK includes the upstream text in the generated module.

## inih r63

The INI provider includes the C stream parser from Ben Hoyt's inih r63. The source and header retain their copyright and BSD-3-Clause notices. Include the complete upstream license alongside the CrispLib MIT license in source redistributions and binary distribution materials. [Upstream revision](https://github.com/benhoyt/inih/tree/611ab51f8dd7ec583543815b0de693495045fbf8) · [Full BSD license](../vendor/inih/LICENSE.txt) · [SPDX file inventory](inih.spdx.json)

The [admission record](../vendor/inih/provenance.json) identifies three upstream files and their pristine and shipped hashes. A [reversible patch](../vendor/inih/freestanding.patch) removes the file and convenience string entry points, replaces locale and string calls with private ASCII operations, removes assertions on the internal callbacks, and explicitly initializes the empty section. The selected stream configuration uses automatic storage and the provider's bounded reader. C++ bindings, tests, examples and upstream build files are outside the distribution. The host qualification reverses the patch offline and verifies both the restored hashes and the shipped inventory. 
