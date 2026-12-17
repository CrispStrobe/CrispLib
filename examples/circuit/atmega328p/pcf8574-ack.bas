1 REM SPDX-License-Identifier: MIT
2 REM A 1 releases the pin for input. A 0 drives the pin low. Read back the levels at the pins.
10 REM PCF8574 expander at address 32. A5 is SCL, A4 is SDA.
12 LATCH%=255: MASK%=4: HIGHBITS%=0
14 CALL clbpcf8574updatelatch(LATCH%, MASK%, HIGHBITS%, D%)
16 IF D% <> 251 THEN 900
20 A%=19: B%=18: C%=32: CALL clbpcf8574write(A%, B%, C%, D%, R%)
21 IF R% <> 0 THEN 900
30 A%=19: B%=18: C%=32: CALL clbpcf8574read(A%, B%, C%, R%)
31 IF R% <> 250 THEN 900
32 P%=0: CALL clbpcf8574pin(R%, P%, LV%)
33 IF LV% <> 0 THEN 900
40 A%=19: B%=18: C%=33: CALL clbpcf8574read(A%, B%, C%, R%)
41 IF R% <> -3 THEN 900
800 PRINT "I2C OK"
810 END
900 PRINT "I2C ERROR"
910 END
950 DATA 0
