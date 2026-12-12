10 REM SPDX-License-Identifier: MIT
20 PB%=0: PL%=7: CT%=5: MS%=1: ST%=0: HI%=1
30 CALL clbgpioinputpullup(PB%,RS%)
40 IF RS% <> 0 THEN 900
50 CALL clbgpiooutput(PL%,RS%)
60 IF RS% <> 0 THEN 900
70 CALL clbgpiowrite(PL%,HI%,RS%)
80 IF RS% <> 0 THEN 900
90 CALL clbdelayms(MS%,RS%)
100 IF RS% <> 0 THEN 900
110 CALL clbgpioread(PB%,LV%)
120 IF LV% < 0 THEN 900
130 LV%=1-LV%
140 CALL clbbuttondebounce(ST%,LV%,CT%,RS%)
150 IF RS% < 0 THEN 900
160 ST%=RS%: LV%=1-(ST%-2*(ST%\2))
170 CALL clbgpiowrite(PL%,LV%,RS%)
180 IF RS%=0 THEN 90
900 CALL clbgpiowrite(PL%,HI%,RS%)
910 PRINT "GPIO ERROR"
920 END
