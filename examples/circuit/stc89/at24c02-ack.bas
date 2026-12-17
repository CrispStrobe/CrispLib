10 REM AT24C02 EEPROM
11 REM EEPROM offsets are 0 to 255. Write one byte, wait for programming, then read the same offset.
20 A%=6: B%=7: C%=80: D%=7: E%=91: CALL clbeepromwritebyte(A%, B%, C%, D%, E%, R%)
21 IF R% <> 0 THEN 900
30 A%=6: B%=7: C%=80: D%=7: CALL clbeepromreadbyte(A%, B%, C%, D%, R%)
31 IF R% <> 91 THEN 900
40 A%=6: B%=7: C%=81: D%=7: CALL clbeepromreadbyte(A%, B%, C%, D%, R%)
41 IF R% <> -3 THEN 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
950 DATA 0
