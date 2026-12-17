1 REM SPDX-License-Identifier: MIT
5 REM MCP4725 uses SCL pin 5, SDA pin 4, and 7-bit address 97 (hex 61).
6 REM Code 2048 is half scale. Reading address 96 checks the missing-device error.
10 REM MCP4725 DAC
11 SCL%=5: SDA%=4: CALL clbi2cinit(SCL%, SDA%, R%)
12 IF R% <> 0 THEN 900
20 A%=5: B%=4: C%=97: D%=2048: CALL clbdacwrite(A%, B%, C%, D%, R%)
21 IF R% <> 0 THEN 900
30 A%=5: B%=4: C%=97: CALL clbdacread(A%, B%, C%, R%)
31 IF R% <> 2048 THEN 900
40 A%=5: B%=4: C%=96: CALL clbdacread(A%, B%, C%, R%)
41 IF R% <> -3 THEN 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
950 DATA 0
