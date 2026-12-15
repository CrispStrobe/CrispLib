10 REM SPDX-License-Identifier: MIT
20 REM Use the debounced button on PB5 to control the LED on PB3.
30 CALL clbviainit(R%)
40 IF R% <> 0 THEN 900
50 STATE%=1
60 A%=13: CALL clbgpioinput(A%, R%)
70 IF R% <> 0 THEN 900
80 A%=11: CALL clbgpiooutput(A%, R%)
90 IF R% <> 0 THEN 900
100 PRINT "PRESS"
110 A%=13: CALL clbgpioread(A%, R%)
120 LEVEL%=R%
130 A%=STATE%: B%=LEVEL%: C%=3: CALL clbbuttondebounce(A%, B%, C%, R%)
140 STATE%=R%
150 IF STATE% < 0 THEN 900
160 IF STATE% = 0 THEN 200
170 A%=4: CALL clbdelayms(A%, R%)
180 IF R% <> 0 THEN 900
190 GOTO 110
200 A%=11: B%=1: CALL clbgpiowrite(A%, B%, R%)
210 IF R% <> 0 THEN 900
220 PRINT "PRESSED"
230 PRINT "RELEASE"
240 A%=13: CALL clbgpioread(A%, R%)
250 LEVEL%=R%
260 A%=STATE%: B%=LEVEL%: C%=3: CALL clbbuttondebounce(A%, B%, C%, R%)
270 STATE%=R%
280 IF STATE% < 0 THEN 900
290 IF STATE% = 1 THEN 330
300 A%=4: CALL clbdelayms(A%, R%)
310 IF R% <> 0 THEN 900
320 GOTO 240
330 A%=11: B%=0: CALL clbgpiowrite(A%, B%, R%)
340 IF R% <> 0 THEN 900
350 PRINT "RELEASED"
360 PRINT "GPIO OK"
370 END
900 PRINT "GPIO ERROR"
910 END
950 DATA 0
