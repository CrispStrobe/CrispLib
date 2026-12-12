10 REM SPDX-License-Identifier: MIT
20 EN%=8: IN%=12: OU%=16
30 CALL clbmotorbegin(EN%,IN%,OU%,MO%)
40 IF MO% < 0 THEN END
50 MS%=30: CALL clbdelayms(MS%,RS%)
60 IF RS% <> 0 THEN 900
70 CALL clbmotorforward(MO%,RS%)
80 IF RS% <> 0 THEN 900
90 MS%=120: CALL clbdelayms(MS%,RS%)
100 IF RS% <> 0 THEN 900
110 CALL clbmotorcoast(MO%,RS%)
120 IF RS% <> 0 THEN 900
130 MS%=50: CALL clbdelayms(MS%,RS%)
140 IF RS% <> 0 THEN 900
150 CALL clbmotorreverse(MO%,RS%)
160 IF RS% <> 0 THEN 900
170 MS%=130: CALL clbdelayms(MS%,RS%)
180 IF RS% <> 0 THEN 900
190 CALL clbmotorbrake(MO%,RS%)
200 IF RS% <> 0 THEN 900
210 MS%=70: CALL clbdelayms(MS%,RS%)
900 CALL clbmotorcoast(MO%,RS%)
910 END
