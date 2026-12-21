REM SPDX-License-Identifier: MIT
REM Protocol-only check for the CrispBASIC source binding. The fixture
REM replaces the transport and serial read functions, not the driver code.
PROCCircuitI2cDevicesInit
scl%=19
sda%=18
fixtureCalls%=0
fixtureWaits%=0
IF FNCircuitDs1307Sample(scl%,sda%)<>0 THEN ERROR 100,"RTC TRANSFER"
IF FNCircuitDs1307Halted<>1 OR FNCircuitDs1307Field(2)<>23 OR FNCircuitDs1307Field(4)<>29 THEN ERROR 100,"RTC DATA"
IF FNCircuitDs1307Select(scl%,sda%)<>0 THEN ERROR 100,"RTC SELECT"
IF FNCircuitDs1307SetDateTime(2027,2,29,0,0,0)<>-1 THEN ERROR 100,"RTC DATE"
IF FNCircuitMcp23017ConfigurePort(scl%,sda%,&21,1,&F0,&F0)<>0 THEN ERROR 100,"PORT SETUP"
IF FNCircuitMcp23017WritePort(scl%,sda%,&21,1,&0A)<>0 THEN ERROR 100,"PORT OUTPUT"
IF FNCircuitMcp23017ReadPort(scl%,sda%,&21,1)<>&FA THEN ERROR 100,"PORT INPUT"
IF FNCircuitMcp23017ReadPort(scl%,sda%,&21,2)<>-1 THEN ERROR 100,"PORT RANGE"
IF FNCircuitDs1621Start(scl%,sda%,&4F)<>0 THEN ERROR 100,"THERMOMETER START"
IF FNCircuitDs1621Sample(scl%,sda%,&4F)<>-8 THEN ERROR 100,"THERMOMETER READINESS"
IF FNCircuitDs1621HalfDegrees<>-32768 THEN ERROR 100,"THERMOMETER EMPTY"
IF FNCircuitDs1621Sample(scl%,sda%,&4F)<>0 OR FNCircuitDs1621HalfDegrees<>-51 THEN ERROR 100,"THERMOMETER DATA"
IF FNCircuitDs1621Stop(scl%,sda%,&4F)<>0 THEN ERROR 100,"THERMOMETER STOP"
IF FNCircuitAdxl345Begin(scl%,sda%,&1D)<>0 THEN ERROR 100,"ACCELEROMETER SETUP"
IF FNCircuitAdxl345Sample(scl%,sda%,&1D)<>0 THEN ERROR 100,"ACCELEROMETER READ"
IF FNCircuitAdxl345Axis(0)<>128 OR FNCircuitAdxl345Axis(1)<>-256 OR FNCircuitAdxl345Axis(2)<>291 THEN ERROR 100,"ACCELEROMETER DATA"
IF FNCircuitSht3xSample(scl%,sda%,&44)<>0 THEN ERROR 100,"HUMIDITY SAMPLE"
IF FNCircuitSht3xCentidegrees<>8552 OR FNCircuitSht3xHundredthsRH<>7458 THEN ERROR 100,"HUMIDITY DATA"
IF FNCircuitSht3xSample(scl%,sda%,&44)<>-9 OR FNCircuitSht3xHundredthsRH<>-1 THEN ERROR 100,"HUMIDITY CRC"
IF fixtureCalls%<>20 OR fixtureWaits%<>2 THEN ERROR 100,"INCOMPLETE TRACE"
PRINT "PASS"
END

DEF FNi2cTransfer(pins%,packet%)
LOCAL header%, written%, readCount%, first%, second%, address%, expected$
IF pins%<>19*128+18 THEN ERROR 100,"PINS"
header%=packet% DIV 65536
address%=header% DIV 64
written%=(header% MOD 64) DIV 16
readCount%=header% MOD 16
first%=(packet% DIV 256) MOD 256
second%=packet% MOD 256
fixtureReply$=""
CASE fixtureCalls% OF
WHEN 0: expected$="104,1,7,0,0":fixtureReply$="D9587104290228"
WHEN 1: expected$="33,2,0,13,240"
WHEN 2: expected$="33,2,0,1,240"
WHEN 3: expected$="33,2,0,21,10"
WHEN 4: expected$="33,1,1,19,0":fixtureReply$="FA"
WHEN 5: expected$="79,1,0,238,0"
WHEN 6: expected$="79,1,1,172,0":fixtureReply$="00"
WHEN 7: expected$="79,1,1,172,0":fixtureReply$="80"
WHEN 8: expected$="79,1,2,170,0":fixtureReply$="E680"
WHEN 9: expected$="79,1,0,34,0"
WHEN 10: expected$="29,1,1,0,0":fixtureReply$="E5"
WHEN 11: expected$="29,2,0,45,0"
WHEN 12: expected$="29,2,0,49,11"
WHEN 13: expected$="29,2,0,44,10"
WHEN 14: expected$="29,2,0,45,8"
WHEN 15: expected$="29,1,6,50,0":fixtureReply$="800000FF2301"
WHEN 16,18: expected$="68,2,0,36,0"
WHEN 17: expected$="68,0,6,0,0":fixtureReply$="BEEF92BEEF92"
WHEN 19: expected$="68,0,6,0,0":fixtureReply$="BEEF92BEEF93"
OTHERWISE ERROR 100,"EXTRA FRAME"
ENDCASE
IF STR$(address%)+","+STR$(written%)+","+STR$(readCount%)+","+STR$(first%)+","+STR$(second%)<>expected$ THEN ERROR 100,"WRONG FRAME"
fixtureCalls%+=1
=0

DEF FNserialByte(index%)
LOCAL digits$, high%, low%
digits$="0123456789ABCDEF"
IF index%<0 OR 2*index%+2>LEN(fixtureReply$) THEN ERROR 100,"READ OVERRUN"
high%=INSTR(digits$,MID$(fixtureReply$,2*index%+1,1))-1
low%=INSTR(digits$,MID$(fixtureReply$,2*index%+2,1))-1
=16*high%+low%

DEF PROCdelay(ms%)
IF ms%<>15 OR fixtureCalls%<>17+2*fixtureWaits% THEN ERROR 100,"WRONG WAIT"
fixtureWaits%+=1
ENDPROC
