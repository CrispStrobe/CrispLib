REM SPDX-License-Identifier: MIT
REM Requires i2c-transfer.bas.
DEF FNcleepromwrite(pins%, address%, word%, octet%)
LOCAL status%
IF address% < &50 OR address% > &57 OR word% < 0 OR word% > 255 OR octet% < 0 OR octet% > 255 THEN =-1
status% = FNcli2cx(pins%, address%, 2, 0, word%, octet%)
IF status% THEN =status%
PROCdelay(5)
=0

DEF FNcleepromread(pins%, address%, word%)
LOCAL status%
IF address% < &50 OR address% > &57 OR word% < 0 OR word% > 255 THEN =-1
status% = FNcli2cx(pins%, address%, 1, 1, word%, 0)
IF status% THEN =status%
=FNserialByte(0)

DEF PROCcleepromallocate
IF clEepromAllocated% = 0 THEN
    DIM clEepromBuffer%(15)
    clEepromAllocated% = 1
ENDIF
ENDPROC

DEF FNcleepromselect(scl%, sda%, address%)
IF scl% = sda% OR address% < &50 OR address% > &57 THEN =-1
clEepromPins% = scl% * 128 + sda%
clEepromAddress% = address%
=0

DEF FNcleepromput(slot%, octet%)
IF slot% < 0 OR slot% > 15 OR octet% < 0 OR octet% > 255 THEN =-1
PROCcleepromallocate
clEepromBuffer%(slot%) = octet%
=0

DEF FNcleepromget(slot%)
IF slot% < 0 OR slot% > 15 THEN =-1
PROCcleepromallocate
=clEepromBuffer%(slot%)

DEF FNcleepromcompleted
=clEepromDone%

DEF FNcleepromblock(start%, count%, save%)
LOCAL size%, word%, status%, slot%
clEepromDone% = 0
IF clEepromAddress% = 0 OR start% < 0 OR start% > 256 THEN =-1
IF count% < 0 OR count% > 16 OR count% > 256-start% THEN =-1
PROCcleepromallocate
WHILE clEepromDone% < count%
    word% = start% + clEepromDone%
    size% = 8
    IF save% THEN size% = 8 - word% MOD 8
    IF size% > count% - clEepromDone% THEN size% = count% - clEepromDone%
    IF save% THEN
        status% = FNcleeprompage(word%, clEepromDone%, size%)
        IF status% THEN =status%
    ELSE
        status% = FNcli2cx(clEepromPins%, clEepromAddress%, 1, size%, word%, 0)
        IF status% THEN =status%
        FOR slot% = 0 TO size%-1
            clEepromBuffer%(clEepromDone%+slot%) = FNserialByte(slot%)
        NEXT slot%
    ENDIF
    clEepromDone% = clEepromDone% + size%
ENDWHILE
=0

DEF FNcleeprompage(word%, first%, size%)
LOCAL status%, slot%, elapsed%
status% = FNcli2cframebegin(clEepromPins%, clEepromAddress%, size%+1, 0)
IF status% THEN =status%
status% = FNcli2cframepair(clEepromPins%, word%, clEepromBuffer%(first%))
IF status% THEN =status%
slot% = first% + 1
WHILE slot% + 1 < first% + size%
    status% = FNcli2cframepair(clEepromPins%, clEepromBuffer%(slot%), clEepromBuffer%(slot%+1))
    IF status% THEN =status%
    slot% = slot% + 2
ENDWHILE
IF slot% < first% + size% THEN
    status% = FNcli2cframeoctet(clEepromPins%, clEepromBuffer%(slot%))
    IF status% THEN =status%
ENDIF
status% = FNcli2cframecommit(clEepromPins%)
IF status% THEN =status%
FOR elapsed% = 0 TO 5
    status% = FNcli2cframebegin(clEepromPins%, clEepromAddress%, 0, 0)
    IF status% THEN =status%
    status% = FNcli2cframecommit(clEepromPins%)
    IF status% <> -3 OR elapsed% = 5 THEN =status%
    PROCdelay(1)
NEXT elapsed%
=status%
