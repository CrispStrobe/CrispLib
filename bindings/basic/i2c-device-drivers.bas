REM SPDX-License-Identifier: MIT
REM Requires i2c-transfer.bas, ds3231.bas and i2c-sensors.bas.
REM pins% is SCL * 128 + SDA. Addresses are seven-bit values.

REM Call once after starting the interpreter, before using a sample or getter.
DEF PROCCircuitI2cDevicesInit
DIM clDs1307Fields%(6), clAdxl345Axes%(2)
clDs1307Ready%=0
clDs1307Selected%=0
clDs1621Ready%=0
clAdxl345Ready%=0
clSht3xReady%=0
ENDPROC

DEF FNclDs1307Sample(pins%)
LOCAL status%, field%, decoded%
clDs1307Ready%=0
status%=FNcli2cx(pins%, &68, 1, 7, 0, 0)
IF status% THEN =status%
clDs1307Halted%=FNserialByte(0) DIV 128
FOR field%=0 TO 6
    decoded%=FNclrtcdecode(field%, FNserialByte(field%))
    IF decoded%<0 THEN =decoded%
    clDs1307Fields%(field%)=decoded%
NEXT
clDs1307Ready%=1
=0

DEF FNclDs1307Field(field%)
IF clDs1307Ready%=0 OR field%<0 OR field%>6 THEN =-1
=clDs1307Fields%(field%)

DEF FNclDs1307Halted
IF clDs1307Ready%=0 THEN =-1
=clDs1307Halted%

DEF FNclDs1307Select(scl%,sda%)
clDs1307Selected%=0
IF scl%=sda% THEN =-1
clDs1307Pins%=scl%*128+sda%
clDs1307Selected%=1
=0

DEF FNclDs1307SetDateTime(year%,month%,day%,hour%,minute%,second%)
IF clDs1307Selected%=0 THEN =-1
IF year%<2000 OR year%>2099 OR month%<1 OR month%>12 OR day%<1 OR day%>31 THEN =-1
IF hour%<0 OR hour%>23 OR minute%<0 OR minute%>59 OR second%<0 OR second%>59 THEN =-1
clDs1307Ready%=0
REM Both clocks use the same seven BCD time registers.
=FNclrtcsetdatetimeonbus(clDs1307Pins%,year%,month%,day%,hour%,minute%,second%)

DEF FNclmcp23017valid(address%,port%)
=(address%>=&20 AND address%<=&27 AND port%>=0 AND port%<=1)

DEF FNclMcp23017ConfigurePort(pins%,address%,port%,inputs%,pullups%)
LOCAL status%
IF NOT FNclmcp23017valid(address%,port%) THEN =-1
IF inputs%<0 OR inputs%>255 OR pullups%<0 OR pullups%>255 THEN =-1
status%=FNcli2cx(pins%,address%,2,0,&0C+port%,pullups%)
IF status% THEN =status%
=FNcli2cx(pins%,address%,2,0,port%,inputs%)

DEF FNclMcp23017WritePort(pins%,address%,port%,levels%)
IF NOT FNclmcp23017valid(address%,port%) THEN =-1
=FNcli2cx(pins%,address%,2,0,&14+port%,levels%)

DEF FNclMcp23017ReadPort(pins%,address%,port%)
LOCAL status%
IF NOT FNclmcp23017valid(address%,port%) THEN =-1
status%=FNcli2cx(pins%,address%,1,1,&12+port%,0)
IF status% THEN =status%
=FNserialByte(0)

DEF FNclDs1621Start(pins%,address%)
clDs1621Ready%=0
IF address%<&48 OR address%>&4F THEN =-1
=FNcli2cx(pins%,address%,1,0,&EE,0)

DEF FNclDs1621Stop(pins%,address%)
clDs1621Ready%=0
IF address%<&48 OR address%>&4F THEN =-1
=FNcli2cx(pins%,address%,1,0,&22,0)

DEF FNclDs1621Sample(pins%,address%)
LOCAL status%, whole%
clDs1621Ready%=0
IF address%<&48 OR address%>&4F THEN =-1
status%=FNcli2cx(pins%,address%,1,1,&AC,0)
IF status% THEN =status%
IF FNserialByte(0)<128 THEN =-8
status%=FNcli2cx(pins%,address%,1,2,&AA,0)
IF status% THEN =status%
whole%=FNserialByte(0)
IF whole%>=128 THEN whole%=whole%-256
clDs1621Value%=whole%*2+FNserialByte(1) DIV 128
clDs1621Ready%=1
=0

DEF FNclDs1621HalfDegrees
IF clDs1621Ready%=0 THEN =-32768
=clDs1621Value%

DEF FNclAdxl345Begin(pins%,address%)
LOCAL status%
clAdxl345Ready%=0
IF address%<>&53 AND address%<>&1D THEN =-1
status%=FNclsensorid(pins%,address%,0,&E5)
IF status% THEN =status%
status%=FNcli2cx(pins%,address%,2,0,&2D,0)
IF status% THEN =status%
status%=FNcli2cx(pins%,address%,2,0,&31,&0B)
IF status% THEN =status%
status%=FNcli2cx(pins%,address%,2,0,&2C,&0A)
IF status% THEN =status%
=FNcli2cx(pins%,address%,2,0,&2D,8)

DEF FNclAdxl345Sample(pins%,address%)
LOCAL status%, axis%, word%
clAdxl345Ready%=0
IF address%<>&53 AND address%<>&1D THEN =-1
status%=FNcli2cx(pins%,address%,1,6,&32,0)
IF status% THEN =status%
FOR axis%=0 TO 2
    word%=FNserialByte(2*axis%)+256*FNserialByte(2*axis%+1)
    IF word%>=32768 THEN word%=word%-65536
    clAdxl345Axes%(axis%)=word%
NEXT
clAdxl345Ready%=1
=0

DEF FNclAdxl345Axis(axis%)
IF clAdxl345Ready%=0 OR axis%<0 OR axis%>2 THEN =-32768
=clAdxl345Axes%(axis%)

DEF FNclSht3xSample(pins%,address%)
LOCAL status%, temp%, humidity%
clSht3xReady%=0
IF address%<>&44 AND address%<>&45 THEN =-1
status%=FNcli2cx(pins%,address%,2,0,&24,0)
IF status% THEN =status%
PROCdelay(15)
status%=FNcli2cx(pins%,address%,0,6,0,0)
IF status% THEN =status%
IF FNclgascrc(0)<>FNserialByte(2) OR FNclgascrc(3)<>FNserialByte(5) THEN =-9
temp%=256*FNserialByte(0)+FNserialByte(1)
humidity%=256*FNserialByte(3)+FNserialByte(4)
clSht3xTemp%=(17500*temp%+32767) DIV 65535 - 4500
clSht3xHumidity%=(10000*humidity%+32767) DIV 65535
clSht3xReady%=1
=0

DEF FNclSht3xCentidegrees
IF clSht3xReady%=0 THEN =-32768
=clSht3xTemp%

DEF FNclSht3xHundredthsRH
IF clSht3xReady%=0 THEN =-1
=clSht3xHumidity%
