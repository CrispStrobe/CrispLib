10 REM SPDX-License-Identifier: MIT
20 REM Use the debounced button on P0 to control the LED on P16.
50 STATE%=1
60 A%=0: CALL clbgpioinputpullup(A%, R%)
70 IF R% <> 0 THEN 900
80 A%=16: CALL clbgpiooutput(A%, R%)
90 IF R% <> 0 THEN 900
100 PHASE%=1: CALL clbstep(PHASE%)
110 A%=0: CALL clbgpioread(A%, R%)
120 LEVEL%=R%
130 A%=STATE%: B%=LEVEL%: C%=3: CALL clbbuttondebounce(A%, B%, C%, R%)
140 STATE%=R%
150 IF STATE% < 0 THEN 900
160 IF STATE% = 0 THEN 200
170 A%=4: CALL clbdelayms(A%, R%)
180 IF R% <> 0 THEN 900
190 GOTO 110
200 A%=16: B%=1: CALL clbgpiowrite(A%, B%, R%)
210 IF R% <> 0 THEN 900
220 PHASE%=6: CALL clbstep(PHASE%)
230 PHASE%=2: CALL clbstep(PHASE%)
240 A%=0: CALL clbgpioread(A%, R%)
250 LEVEL%=R%
260 A%=STATE%: B%=LEVEL%: C%=3: CALL clbbuttondebounce(A%, B%, C%, R%)
270 STATE%=R%
280 IF STATE% < 0 THEN 900
290 IF STATE% = 1 THEN 330
300 A%=4: CALL clbdelayms(A%, R%)
310 IF R% <> 0 THEN 900
320 GOTO 240
330 A%=16: B%=0: CALL clbgpiowrite(A%, B%, R%)
340 IF R% <> 0 THEN 900
350 PHASE%=7: CALL clbstep(PHASE%)
360 STATUS%=0: CALL clbreport(STATUS%)
370 END
900 STATUS%=1: CALL clbreport(STATUS%)
910 END
950 DATA 0
