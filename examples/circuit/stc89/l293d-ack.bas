10 REM SPDX-License-Identifier: MIT
20 EN%=6: IN%=4: OU%=5
30 CALL clbmotorbegin(EN%,IN%,OU%,MO%)
40 IF MO% < 0 THEN 910
50 MS%=40: CALL clbdelayms(MS%,RS%)
60 IF RS% <> 0 THEN 900
70 CALL clbmotorforward(MO%,RS%)
80 IF RS% <> 0 THEN 900
90 MS%=250: CALL clbdelayms(MS%,RS%)
100 IF RS% <> 0 THEN 900
110 CALL clbmotorcoast(MO%,RS%)
120 IF RS% <> 0 THEN 900
130 MS%=160: CALL clbdelayms(MS%,RS%)
140 IF RS% <> 0 THEN 900
150 CALL clbmotorreverse(MO%,RS%)
160 IF RS% <> 0 THEN 900
170 MS%=260: CALL clbdelayms(MS%,RS%)
180 IF RS% <> 0 THEN 900
190 CALL clbmotorbrake(MO%,RS%)
200 IF RS% <> 0 THEN 900
210 MS%=120: CALL clbdelayms(MS%,RS%)
220 IF RS% <> 0 THEN 900
230 CALL clbmotorcoast(MO%,RS%)
240 IF RS% <> 0 THEN 900
250 PRINT "MOTOR OK"
260 END
900 CALL clbmotorcoast(MO%,RS%)
910 PRINT "MOTOR ERROR"
920 END
