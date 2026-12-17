REM SPDX-License-Identifier: MIT
REM Uno Circuit bridge. The paired octets preserve unsigned and signed ADC words.
DEF FNclsensorfields(kind%,address%)
IF kind%=1 AND address%=&29 THEN =4
IF kind%=2 AND address%>=&40 AND address%<=&4F THEN =2
IF kind%=3 AND (address%=&68 OR address%=&69) THEN =7
IF kind%=4 AND address%=&10 THEN =2
IF kind%=5 AND address%=&58 THEN =2
=-1

DEF FNclsensorid(pins%,address%,reg%,id%)
LOCAL status%
status%=FNcli2cx(pins%,address%,1,1,reg%,0)
IF status%<>0 THEN =status%
IF FNserialByte(0)<>id% THEN =-7
=0

DEF FNclsensorinit(pins%,address%,kind%)
LOCAL status%
clSensorReady%=0
IF FNclsensorfields(kind%,address%)<0 THEN =-1
IF kind%=1 THEN
    status%=FNclsensorid(pins%,address%,&92,&44)
    IF status%<>0 THEN =status%
    status%=FNcli2cx(pins%,address%,2,0,&80,1)
    IF status%<>0 THEN =status%
    PROCdelay(3)
    status%=FNcli2cx(pins%,address%,2,0,&81,&C0)
    IF status%<>0 THEN =status%
    status%=FNcli2cx(pins%,address%,2,0,&8F,0)
    IF status%<>0 THEN =status%
    status%=FNcli2cx(pins%,address%,2,0,&80,3)
    IF status%<>0 THEN =status%
    PROCdelay(180)
    =0
ENDIF
IF kind%=2 THEN =FNcli2cx(pins%,address%,1,2,0,0)
IF kind%=3 THEN
    status%=FNclsensorid(pins%,address%,&75,&68)
    IF status%<>0 THEN =status%
    status%=FNcli2cx(pins%,address%,2,0,&6B,1)
    IF status%<>0 THEN =status%
    status%=FNcli2cx(pins%,address%,2,0,&1B,0)
    IF status%<>0 THEN =status%
    status%=FNcli2cx(pins%,address%,2,0,&1C,0)
    IF status%<>0 THEN =status%
    PROCdelay(100)
    =0
ENDIF
IF kind%=4 THEN
    IF pins%<0 OR pins%>16383 THEN =-1
    REM A three-byte write from BASIC appends a zero after the two packed bytes.
    status%=FNi2cTransfer(pins%,(address%*64+3*16)*65536)
    IF status%<>0 THEN =status%
    PROCdelay(110)
    =0
ENDIF
=-1

DEF FNclgascrc(offset%)
LOCAL i%,bit%,state%
state%=255
FOR i%=offset% TO offset%+1
    state%=state% EOR FNserialByte(i%)
    FOR bit%=1 TO 8
        IF state%>=128 THEN state%=((state%*2) AND 255) EOR &31 ELSE state%=(state%*2) AND 255
    NEXT
NEXT
=state%

DEF FNclsensorread(pins%,address%,kind%)
LOCAL fields%,status%,i%,reg%,reverse%,stride%
clSensorReady%=0
fields%=FNclsensorfields(kind%,address%)
IF fields%<0 THEN =-1
IF clSensorAllocated%=0 THEN DIM clSensorData%(13):clSensorAllocated%=1
reverse%=0
stride%=2
IF kind%=1 THEN
    status%=FNcli2cx(pins%,address%,1,1,&93,0)
    IF status%<>0 THEN =status%
    IF (FNserialByte(0) AND 1)=0 THEN =-8
    status%=FNcli2cx(pins%,address%,1,8,&B4,0)
ENDIF
IF kind%=3 THEN
    reverse%=1
    status%=FNcli2cx(pins%,address%,1,14,&3B,0)
ENDIF
IF kind%=5 THEN
    reverse%=1
    stride%=3
    status%=FNcli2cx(pins%,address%,2,0,&20,&50)
    IF status%<>0 THEN =status%
    PROCdelay(25)
    status%=FNcli2cx(pins%,address%,0,6,0,0)
    IF status%<>0 THEN =status%
    IF FNclgascrc(0)<>FNserialByte(2) OR FNclgascrc(3)<>FNserialByte(5) THEN =-9
ENDIF
IF kind%=2 OR kind%=4 THEN
    reg%=4
    IF kind%=2 THEN reg%=1:reverse%=1
    FOR i%=0 TO 1
        status%=FNcli2cx(pins%,address%,1,2,reg%+i%,0)
        IF status%<>0 THEN =status%
        clSensorData%(2*i%)=FNserialByte(reverse%)
        clSensorData%(2*i%+1)=FNserialByte(1-reverse%)
    NEXT
ELSE
    IF status%<>0 THEN =status%
    FOR i%=0 TO fields%-1
        clSensorData%(2*i%)=FNserialByte(stride%*i%+reverse%)
        clSensorData%(2*i%+1)=FNserialByte(stride%*i%+1-reverse%)
    NEXT
ENDIF
clSensorKind%=kind%
clSensorReady%=fields%
=0

DEF FNclsensorbyte(field%,byte%)
IF field%<0 OR field%>=clSensorReady% OR byte%<0 OR byte%>1 THEN =-1
=clSensorData%(field%*2+byte%)
