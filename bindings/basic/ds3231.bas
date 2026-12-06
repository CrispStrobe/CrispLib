REM SPDX-License-Identifier: MIT
REM Requires i2c-transfer.bas. Read decoded fields before the next serial transfer.
DEF FNclrtcsnapshot(pins%)
LOCAL status%, field%, value%
status% = FNcli2cx(pins%, &68, 1, 7, 0, 0)
IF status% THEN =status%
FOR field% = 0 TO 6
    value% = FNclrtcfield(field%)
    IF value% < 0 THEN =value%
NEXT field%
=0

DEF FNclrtcfield(field%)
LOCAL raw%, value%, pm%
IF field% < 0 OR field% > 6 THEN =-1
raw% = FNserialByte(field%)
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
