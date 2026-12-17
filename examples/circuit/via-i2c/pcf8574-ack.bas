1 REM SPDX-License-Identifier: MIT
2 REM A 1 releases the pin for input. A 0 drives the pin low. Read back the levels at the pins.
10 REM PCF8574 expander
12 CALL clbviai2cinit(R%)
13 IF R% <> 0 THEN 900
20 A%=14: B%=15: C%=32: D%=251: CALL clbpcf8574write(A%, B%, C%, D%, R%)
21 IF R% <> 0 THEN 900
30 A%=14: B%=15: C%=32: CALL clbpcf8574read(A%, B%, C%, R%)
31 IF R% <> 250 THEN 900
40 A%=14: B%=15: C%=33: CALL clbpcf8574read(A%, B%, C%, R%)
41 IF R% <> -3 THEN 900
800 PRINT "I2C OK"
810 END
900 PRINT "I2C ERROR"
910 END
950 DATA 0
