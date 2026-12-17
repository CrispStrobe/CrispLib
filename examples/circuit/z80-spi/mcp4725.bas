1 REM SPDX-License-Identifier: MIT
10 REM MCP4725 DAC on the I2C bus
11 REM SCL is the clock pin and SDA is the data pin
12 scl% = 14: sda% = 15
13 REM 97 is the module's unshifted 7-bit address (hex 61)
14 address% = 97
15 REM 2048 is half scale on the 12-bit DAC (about 2.5 V on the 5 V fixture)
16 code% = 2048
17 REM This fixture has no device at address 96 (hex 60)
18 unusedAddress% = 96
20 IF FNCircuitDacWrite(scl%, sda%, address%, code%) <> 0 THEN GOTO 900
30 IF FNCircuitDacRead(scl%, sda%, address%) <> code% THEN GOTO 900
40 IF FNCircuitDacRead(scl%, sda%, unusedAddress%) <> -3 THEN GOTO 900
800 PRINT "I2C OK"
810 END
900 PRINT "I2C ERROR"
910 END
