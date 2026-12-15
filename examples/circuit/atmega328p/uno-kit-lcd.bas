10 REM SPDX-License-Identifier: MIT
20 IF FNCircuitParallelLcdBegin <> 0 THEN END
30 IF FNCircuitParallelLcdText("CrispLib on Uno") <> 0 THEN END
40 IF FNCircuitParallelLcdCursor(0, 1) <> 0 THEN END
50 status% = FNCircuitParallelLcdText("Pascal / BASIC")
60 END
