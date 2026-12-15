10 REM SPDX-License-Identifier: MIT
20 REM LCD RS D12, E D11, DB4..DB7 D5..D2, RW grounded
30 IF FNCircuitParallelLcdBegin <> 0 THEN END
40 IF FNCircuitParallelLcdPut(65) <> 0 OR FNCircuitParallelLcdPut(66) <> 0 THEN END
50 REM From row two, column two, write 321 right to left to get 123.
60 IF FNCircuitParallelLcdRightToLeft <> 0 OR FNCircuitParallelLcdCursor(2, 1) <> 0 THEN END
70 IF FNCircuitParallelLcdPut(51) <> 0 OR FNCircuitParallelLcdPut(50) <> 0 OR FNCircuitParallelLcdPut(49) <> 0 THEN END
80 IF FNCircuitParallelLcdAutoscroll(1) <> 0 OR FNCircuitParallelLcdCursor(4, 1) <> 0 THEN END
90 IF FNCircuitParallelLcdPut(33) <> 0 THEN END
100 REM Updating direction keeps autoscroll on.
110 IF FNCircuitParallelLcdLeftToRight <> 0 OR FNCircuitParallelLcdCursor(2, 0) <> 0 THEN END
120 IF FNCircuitParallelLcdPut(67) <> 0 OR FNCircuitParallelLcdPut(68) <> 0 THEN END
130 IF FNCircuitParallelLcdAutoscroll(0) <> 0 OR FNCircuitParallelLcdPut(69) <> 0 THEN END
140 REM Home reveals ABCDE and 123 ! on the two rows.
150 status% = FNCircuitParallelLcdHome
160 END
