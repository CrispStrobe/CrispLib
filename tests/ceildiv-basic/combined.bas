10 REM Allocate 128-byte blocks and group them into batches. SPDX-License-Identifier: MIT
20 bytes%=32767:blocksize%=128:batchsize%=16
30 PRINT ;FNclceildiv(bytes%,blocksize%)
40 PRINT ;FNclceildiv(FNclceildiv(bytes%,blocksize%),batchsize%)
50 END
