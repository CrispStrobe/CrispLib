// SPDX-License-Identifier: MIT
// Standalone compiled application. The host supplies only WASI Preview 1.
import {readFileSync} from 'node:fs';
import {WASI} from 'node:wasi';

const command = await WebAssembly.compile(readFileSync(process.argv[2]));
const permitted = new Set(['fd_close', 'fd_seek', 'fd_write', 'proc_exit', 'clock_time_get']);
for (const item of WebAssembly.Module.imports(command)) {
    if (item.module !== 'wasi_snapshot_preview1' || !permitted.has(item.name))
        throw new Error(`unexpected application import: ${item.module}.${item.name}`);
}
const host = new WASI({version: 'preview1', args: [], env: {}, preopens: {}, returnOnExit: true});
process.exitCode = host.start(await WebAssembly.instantiate(command, host.getImportObject()));
