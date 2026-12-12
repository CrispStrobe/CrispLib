10 REM SPDX-License-Identifier: MIT
20 PB%=0: PL%=16: CT%=5: ST%=0
30 CALL clbgpioinputpullup(PB%,RS%)
40 IF RS% <> 0 THEN END
50 CALL clbgpiooutput(PL%,RS%)
60 IF RS% <> 0 THEN END
70 CALL clbgpioread(PB%,LV%)
80 IF LV% < 0 THEN 900
90 LV%=1-LV%
100 CALL clbbuttondebounce(ST%,LV%,CT%,RS%)
110 IF RS% < 0 THEN 900
120 ST%=RS%: LV%=ST%-2*(ST%\2)
130 CALL clbgpiowrite(PL%,LV%,RS%)
140 IF RS% <> 0 THEN 900
150 CALL clbdelayms(CT%,RS%)
160 IF RS%=0 THEN 70
900 LV%=0: CALL clbgpiowrite(PL%,LV%,RS%)
910 END
