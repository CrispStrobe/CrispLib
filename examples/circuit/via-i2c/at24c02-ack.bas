1 REM SPDX-License-Identifier: MIT
2 REM EEPROM offsets are 0 to 255. Write one byte, wait for programming, then read the same offset.
10 REM AT24C02 EEPROM
12 CALL clbviai2cinit(R%)
13 IF R% <> 0 THEN 900
20 A%=14: B%=15: C%=80: D%=7: E%=91: CALL clbeepromwritebyte(A%, B%, C%, D%, E%, R%)
21 IF R% <> 0 THEN 900
30 A%=14: B%=15: C%=80: D%=7: CALL clbeepromreadbyte(A%, B%, C%, D%, R%)
31 IF R% <> 91 THEN 900
40 A%=14: B%=15: C%=81: D%=7: CALL clbeepromreadbyte(A%, B%, C%, D%, R%)
41 IF R% <> -3 THEN 900
800 PRINT "I2C OK"
810 END
900 PRINT "I2C ERROR"
910 END
950 DATA 0
