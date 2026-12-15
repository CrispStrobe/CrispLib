10 REM SPDX-License-Identifier: MIT
20 REM LCD RS D12, E D11, DB4..DB7 D5..D2, RW grounded.
30 CALL clbparallellcdbegin(R%)
40 IF R% <> 0 THEN 900
50 C%=65: CALL clbparallellcdput(C%,R%)
60 IF R% <> 0 THEN 900
70 C%=66: CALL clbparallellcdput(C%,R%)
80 IF R% <> 0 THEN 900
90 REM Write 321 right to left to spell 123 on the second row.
100 CALL clbparallellcdrighttoleft(R%)
110 IF R% <> 0 THEN 900
120 X%=2: Y%=1: CALL clbparallellcdcursor(X%,Y%,R%)
130 IF R% <> 0 THEN 900
140 C%=51: CALL clbparallellcdput(C%,R%)
150 IF R% <> 0 THEN 900
160 C%=50: CALL clbparallellcdput(C%,R%)
170 IF R% <> 0 THEN 900
180 C%=49: CALL clbparallellcdput(C%,R%)
190 IF R% <> 0 THEN 900
200 ENABLED%=1: CALL clbparallellcdautoscroll(ENABLED%,R%)
210 IF R% <> 0 THEN 900
220 X%=4: Y%=1: CALL clbparallellcdcursor(X%,Y%,R%)
230 IF R% <> 0 THEN 900
240 C%=33: CALL clbparallellcdput(C%,R%)
250 IF R% <> 0 THEN 900
260 REM A direction change leaves autoscroll enabled.
270 CALL clbparallellcdlefttoright(R%)
280 IF R% <> 0 THEN 900
290 X%=2: Y%=0: CALL clbparallellcdcursor(X%,Y%,R%)
300 IF R% <> 0 THEN 900
310 C%=67: CALL clbparallellcdput(C%,R%)
320 IF R% <> 0 THEN 900
330 C%=68: CALL clbparallellcdput(C%,R%)
340 IF R% <> 0 THEN 900
350 ENABLED%=0: CALL clbparallellcdautoscroll(ENABLED%,R%)
360 IF R% <> 0 THEN 900
370 C%=69: CALL clbparallellcdput(C%,R%)
380 IF R% <> 0 THEN 900
390 REM Home restores the visible origin and reveals ABCDE and 123 !.
400 CALL clbparallellcdhome(R%)
410 IF R% <> 0 THEN 900
420 END
900 PRINT "LCD SETUP OR WRITE FAILED"
910 END
