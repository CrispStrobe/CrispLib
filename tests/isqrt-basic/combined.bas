10 REM Recover a common scale from squared lengths. SPDX-License-Identifier: MIT
20 a%=FNclisqrt(144):b%=FNclisqrt(324)
30 PRINT ;FNclgcd(a%,b%)
40 PRINT ;FNclisqrt(FNclgcd(81,162))
50 END
