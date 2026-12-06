REM SPDX-License-Identifier: MIT
DEF FNclbmpstart(pins%,address%)
LOCAL status%
IF address% <> &76 AND address% <> &77 THEN =-1
status%=FNcli2cx(pins%,address%,1,1,&D0,0)
IF status% <> 0 THEN =status%
IF FNserialByte(0) <> &58 THEN =-1
status%=FNcli2cx(pins%,address%,2,0,&F4,&27)
IF status% <> 0 THEN =status%
PROCdelay(10)
=0
DEF FNclbmpsample(pins%,address%)
LOCAL offset%, i%, status%, pressure%, temp%, v1, v2, fine, t, p
LOCAL trim%()
DIM trim%(11)
clBmpReady%=0
IF address% <> &76 AND address% <> &77 THEN =-1
FOR offset%=0 TO 16 STEP 8
status%=FNcli2cx(pins%,address%,1,8,&88+offset%,0)
IF status% <> 0 THEN =status%
FOR i%=0 TO 3
trim%(offset% DIV 2+i%)=FNserialByte(i%*2)+256*FNserialByte(i%*2+1)
NEXT
NEXT
FOR i%=0 TO 11
IF i% <> 0 AND i% <> 3 AND trim%(i%)>=32768 THEN trim%(i%)=trim%(i%)-65536
NEXT
status%=FNcli2cx(pins%,address%,1,6,&F7,0)
IF status% <> 0 THEN =status%
pressure%=FNserialByte(0)*4096+FNserialByte(1)*16+FNserialByte(2) DIV 16
temp%=FNserialByte(3)*4096+FNserialByte(4)*16+FNserialByte(5) DIV 16
IF pressure%=&80000 OR temp%=&80000 THEN =-1
v1=(temp%/16384-trim%(0)/1024)*trim%(1)
v2=temp%/131072-trim%(0)/8192
fine=v1+v2*v2*trim%(2)
t=fine/51.2
v1=fine/2-64000
v2=v1*v1*trim%(8)/32768+v1*trim%(7)*2
v2=v2/4+trim%(6)*65536.0
v1=(trim%(5)*v1*v1/524288+trim%(4)*v1)/524288
v1=(1+v1/32768)*trim%(3)
IF v1=0 THEN =-1
p=(1048576-pressure%-v2/4096)*6250/v1
p=p+(trim%(11)*p*p/2147483648.0+p*trim%(10)/32768+trim%(9))/16
IF t < -4000.5 OR t > 8500.5 OR p < 30000 OR p > 110000 THEN =-1
clBmpTemp%=INT(t+4000.5)
clBmpPressure%=INT(p/10+0.5)
clBmpReady%=1
=0
DEF FNclbmpfield(selector%)
IF clBmpReady%=0 THEN =-1
IF selector%=0 THEN =clBmpTemp%
IF selector%=1 THEN =clBmpPressure%
=-1
