10 REM SPDX-License-Identifier: MIT
20 REM Read an active-low button on GP2.
50 A%=2: CALL clbgpioinputpullup(A%, R%)
60 IF R% <> 0 THEN 900
70 PHASE%=1: CALL clbstep(PHASE%)
80 A%=2: CALL clbgpioread(A%, R%)
90 LEVEL%=R%
100 IF LEVEL% < 0 THEN 900
110 IF LEVEL% = 0 THEN 150
120 A%=4: CALL clbdelayms(A%, R%)
130 IF R% <> 0 THEN 900
140 GOTO 80
150 PHASE%=6: CALL clbstep(PHASE%)
160 PHASE%=2: CALL clbstep(PHASE%)
170 A%=2: CALL clbgpioread(A%, R%)
180 LEVEL%=R%
190 IF LEVEL% < 0 THEN 900
200 IF LEVEL% = 1 THEN 240
210 A%=4: CALL clbdelayms(A%, R%)
220 IF R% <> 0 THEN 900
230 GOTO 170
240 PHASE%=7: CALL clbstep(PHASE%)
250 STATUS%=0: CALL clbreport(STATUS%)
260 END
900 STATUS%=1: CALL clbreport(STATUS%)
910 END
950 DATA 0
