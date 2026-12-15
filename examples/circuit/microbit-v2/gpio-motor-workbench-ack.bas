10 REM SPDX-License-Identifier MIT
20 REM Button P0, LED P1, motor P8/P12/P16
30 STATE%=1: MOTOR%=-1
50 A%=0: CALL clbgpioinputpullup(A%, RESULT%)
51 IF RESULT% <> 0 THEN 900
60 A%=1: CALL clbgpiooutput(A%, RESULT%)
61 IF RESULT% <> 0 THEN 900
80 A%=8: B%=12: C%=16: CALL clbmotorbegin(A%, B%, C%, MOTOR%)
81 IF MOTOR% < 0 THEN 900
90 A%=1: B%=1: CALL clbgpiowrite(A%, B%, RESULT%)
91 IF RESULT% <> 0 THEN 900
100 A%=20: CALL clbdelayms(A%, RESULT%)
101 IF RESULT% <> 0 THEN 900
110 A%=1: B%=0: CALL clbgpiowrite(A%, B%, RESULT%)
111 IF RESULT% <> 0 THEN 900
119 REM Press and release the button to start the PWM and motor sequence.
120 PHASE%=1: CALL clbstep(PHASE%)
140 A%=20: CALL clbdelayms(A%, RESULT%)
141 IF RESULT% <> 0 THEN 900
142 A%=0: CALL clbgpioread(A%, LEVEL%)
143 C%=3: CALL clbbuttondebounce(STATE%, LEVEL%, C%, UPDATED%)
144 IF UPDATED% < 0 THEN 900
145 STATE%=UPDATED%
150 IF STATE% <> 0 THEN 140
160 PHASE%=2: CALL clbstep(PHASE%)
180 A%=20: CALL clbdelayms(A%, RESULT%)
181 IF RESULT% <> 0 THEN 900
182 A%=0: CALL clbgpioread(A%, LEVEL%)
183 C%=3: CALL clbbuttondebounce(STATE%, LEVEL%, C%, UPDATED%)
184 IF UPDATED% < 0 THEN 900
185 STATE%=UPDATED%
190 IF STATE% <> 1 THEN 180
320 A%=1: B%=25: C%=20: D%=3: CALL clbledpulse(A%, B%, C%, D%, RESULT%)
321 IF RESULT% <> 0 THEN 900
330 A%=1: B%=0: C%=20: D%=1: CALL clbledpulse(A%, B%, C%, D%, RESULT%)
331 IF RESULT% <> 0 THEN 900
340 A%=1: B%=100: C%=20: D%=2: CALL clbledpulse(A%, B%, C%, D%, RESULT%)
341 IF RESULT% <> 0 THEN 900
350 CALL clbmotorforward(MOTOR%, RESULT%)
351 IF RESULT% <> 0 THEN 900
360 A%=70: CALL clbdelayms(A%, RESULT%)
361 IF RESULT% <> 0 THEN 900
370 CALL clbmotorcoast(MOTOR%, RESULT%)
371 IF RESULT% <> 0 THEN 900
380 A%=20: CALL clbdelayms(A%, RESULT%)
381 IF RESULT% <> 0 THEN 900
390 CALL clbmotorreverse(MOTOR%, RESULT%)
391 IF RESULT% <> 0 THEN 900
400 A%=75: CALL clbdelayms(A%, RESULT%)
401 IF RESULT% <> 0 THEN 900
410 CALL clbmotorbrake(MOTOR%, RESULT%)
411 IF RESULT% <> 0 THEN 900
420 A%=25: CALL clbdelayms(A%, RESULT%)
421 IF RESULT% <> 0 THEN 900
430 CALL clbmotorcoast(MOTOR%, RESULT%)
431 IF RESULT% <> 0 THEN 900
800 STATUS%=0: CALL clbreport(STATUS%)
810 END
900 IF MOTOR% < 0 THEN 910
901 CALL clbmotorcoast(MOTOR%, RESULT%)
910 STATUS%=1: CALL clbreport(STATUS%)
920 END
950 DATA 0
