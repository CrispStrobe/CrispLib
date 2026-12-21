REM SPDX-License-Identifier: MIT
REM Requires i2c-transfer.bas. Retain a coherent snapshot across other bus calls.
DEF FNclrtcsnapshot(pins%)
LOCAL status%, field%, value%
clRtcReady% = 0
status% = FNcli2cx(pins%, &68, 1, 7, 0, 0)
IF status% THEN =status%
IF clRtcAllocated% = 0 THEN
    DIM clRtcFields%(6)
    clRtcAllocated% = 1
ENDIF
FOR field% = 0 TO 6
    value% = FNclrtcdecode(field%, FNserialByte(field%))
    IF value% < 0 THEN =value%
    clRtcFields%(field%) = value%
NEXT field%
clRtcReady% = 1
=0

DEF FNclrtcfield(field%)
IF clRtcReady% = 0 OR field% < 0 OR field% > 6 THEN =-1
=clRtcFields%(field%)

DEF FNclrtcdecode(field%, raw%)
LOCAL value%, pm%
CASE field% OF
WHEN 0,1: value%=FNclrtcbcd(raw% AND &7F)
WHEN 2:
    IF (raw% AND &40) <> 0 THEN
        value% = FNclrtcbcd(raw% AND &1F)
        IF value% < 1 OR value% > 12 THEN =-1
        pm% = (raw% AND &20) DIV &20
        value% = value% MOD 12 + pm% * 12
    ELSE
        value%=FNclrtcbcd(raw% AND &3F)
    ENDIF
WHEN 3: value% = raw% AND 7
WHEN 4: value% = FNclrtcbcd(raw% AND &3F)
WHEN 5:
    IF (raw% AND &80) <> 0 THEN =-1
    value% = FNclrtcbcd(raw% AND &1F)
WHEN 6: value% = FNclrtcbcd(raw%)
ENDCASE
IF NOT FNclrtcvalid(field%, value%) THEN =-1
=value%

DEF FNclrtcbcd(raw%)
LOCAL hi%, lo%
hi% = raw% DIV 16
lo% = raw% MOD 16
IF hi% > 9 OR lo% > 9 THEN =-1
=hi% * 10 + lo%

DEF FNclrtcvalid(field%, value%)
IF field% < 0 OR field% > 6 OR value% < 0 THEN =FALSE
IF field% <= 1 THEN =value% <= 59
IF field% = 2 THEN =value% <= 23
IF field% = 3 THEN =value% >= 1 AND value% <= 7
IF field% = 4 THEN =value% >= 1 AND value% <= 31
IF field% = 5 THEN =value% >= 1 AND value% <= 12
=value% <= 99

DEF FNclrtcset(pins%, field%, value%)
IF NOT FNclrtcvalid(field%, value%) THEN =-1
=FNcli2cx(pins%, &68, 2, 0, field%, (value% DIV 10) * 16 + value% MOD 10)

DEF FNclrtcproperty(pins%, property%)
LOCAL status%, raw%
IF property% < 0 OR property% > 2 THEN =-1
IF property% = 1 THEN
    status% = FNcli2cx(pins%, &68, 1, 2, &11, 0)
    IF status% THEN =status%
    raw% = FNserialByte(0)
    IF raw% >= 128 THEN raw% = raw% - 256
    =512 + 4 * raw% + FNserialByte(1) DIV 64
ENDIF
status% = FNcli2cx(pins%, &68, 1, 1, &0F, 0)
IF status% THEN =status%
raw% = FNserialByte(0)
IF property% = 0 THEN =raw% DIV 128
=FNcli2cx(pins%, &68, 2, 0, &0F, (raw% AND &7F) OR 3)

DEF FNclrtcselect(scl%, sda%)
IF scl% = sda% THEN =-1
clRtcPins% = scl% * 128 + sda%
clRtcBusReady% = 1
=0

DEF FNclrtcdays(month%, leap%)
IF month% = 2 THEN =28 + leap%
IF month% = 4 OR month% = 6 OR month% = 9 OR month% = 11 THEN =30
=31

DEF FNclrtcpack(value%)
=(value% DIV 10) * 16 + value% MOD 10

DEF FNclrtcsetdatetime(year%, month%, day%, hour%, minute%, second%)
IF clRtcBusReady% = 0 THEN =-1
=FNclrtcsetdatetimeonbus(clRtcPins%, year%, month%, day%, hour%, minute%, second%)

DEF FNclrtcsetdatetimeonbus(pins%, year%, month%, day%, hour%, minute%, second%)
LOCAL offset%, leap%, days%, monthIndex%, weekday%, status%
offset% = year% - 2000
leap% = 0
IF offset% MOD 4 = 0 THEN leap% = 1
IF day% > FNclrtcdays(month%, leap%) THEN =-1
days% = offset% * 365 + (offset% + 3) DIV 4 + day% - 1
monthIndex% = 1
WHILE monthIndex% < month%
    days% = days% + FNclrtcdays(monthIndex%, leap%)
    monthIndex% = monthIndex% + 1
ENDWHILE
weekday% = (days% + 6) MOD 7 + 1
status% = FNcli2cframebegin(pins%, &68, 8, 0)
IF status% THEN =status%
status% = FNcli2cframepair(pins%, 0, FNclrtcpack(second%))
IF status% THEN =status%
status% = FNcli2cframepair(pins%, FNclrtcpack(minute%), FNclrtcpack(hour%))
IF status% THEN =status%
status% = FNcli2cframepair(pins%, weekday%, FNclrtcpack(day%))
IF status% THEN =status%
status% = FNcli2cframepair(pins%, FNclrtcpack(month%), FNclrtcpack(offset%))
IF status% THEN =status%
=FNcli2cframecommit(pins%)
