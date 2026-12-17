REM SPDX-License-Identifier: MIT
REM Requires pcf8574.bas. pins% is SCL * 256 + SDA.
DEF FNcllcdinit(pins%, address%, backlight%)
LOCAL status%, init%
IF NOT FNcllcdvalid(pins%, address%, backlight%) THEN =-1
PROCdelay(40)
status% = FNclpcfwrite(pins%, address%, backlight% * 8 + 2)
IF status% THEN =status%
status% = FNcllcdnibble(pins%, address%, backlight% * 8, 3)
IF status% THEN =status%
PROCdelay(5)
FOR init% = 1 TO 3
    status% = FNcllcdnibble(pins%, address%, backlight% * 8, 3 - (init% DIV 3))
    IF status% THEN =status%
    PROCdelay(1)
NEXT init%
status% = FNcllcdbyte(pins%, address%, backlight% * 8, &28, 1)
IF status% THEN =status%
status% = FNcllcdbyte(pins%, address%, backlight% * 8, &08, 1)
IF status% THEN =status%
status% = FNcllcdclear(pins%, address%, backlight%)
IF status% THEN =status%
status% = FNcllcdbyte(pins%, address%, backlight% * 8, &06, 1)
IF status% THEN =status%
=FNcllcdbyte(pins%, address%, backlight% * 8, &0C, 1)

DEF FNcllcdclear(pins%, address%, backlight%)
IF NOT FNcllcdvalid(pins%, address%, backlight%) THEN =-1
=FNcllcdbyte(pins%, address%, backlight% * 8, 1, 2)

DEF FNcllcdseek(pins%, address%, backlight%, row%, column%)
=FNcllcdcursor(pins%, address%, backlight%, 0, row%, column%)

DEF FNcllcdcursor(pins%, address%, backlight%, geometry%, row%, column%)
LOCAL offset%
IF NOT FNcllcdvalid(pins%, address%, backlight%) THEN =-1
IF row% < 0 OR column% < 0 THEN =-1
IF geometry%=0 THEN
    IF row% > 1 OR column% >= 16 THEN =-1
ELSE
    IF geometry%<>1 OR row% > 3 OR column% >= 20 THEN =-1
ENDIF
offset%=(row% MOD 2)*64+(row% DIV 2)*20
=FNcllcdbyte(pins%, address%, backlight% * 8, 128 + offset% + column%, 1)

DEF FNcllcdput(pins%, address%, backlight%, octet%)
IF NOT FNcllcdvalid(pins%, address%, backlight%) THEN =-1
IF octet% < 0 OR octet% > 255 THEN =-1
=FNcllcdbyte(pins%, address%, backlight% * 8 + 1, octet%, 1)

DEF FNcllcdtext(pins%, address%, backlight%, text$)
LOCAL char%, status%
IF NOT FNcllcdvalid(pins%, address%, backlight%) THEN =-1
IF LEN(text$) = 0 THEN =0
FOR char% = 1 TO LEN(text$)
    status% = FNcllcdput(pins%, address%, backlight%, ASC(MID$(text$, char%, 1)))
    IF status% THEN =status%
NEXT char%
=0

DEF FNcllcdvalid(pins%, address%, backlight%)
=(pins% >= 0 AND pins% <= 65535) AND FNclpcfvalid(address%) AND (backlight% = 0 OR backlight% = 1)

DEF FNcllcdbyte(pins%, address%, control%, octet%, wait%)
LOCAL status%
status% = FNcllcdnibble(pins%, address%, control%, octet% DIV 16)
IF status% THEN =status%
status% = FNcllcdnibble(pins%, address%, control%, octet% MOD 16)
IF status% THEN =status%
PROCdelay(wait%)
=0

DEF FNcllcdnibble(pins%, address%, control%, nibble%)
LOCAL value%, status%, released%
value% = nibble% * 16 + control%
status% = FNclpcfwrite(pins%, address%, value%)
IF status% THEN =status%
status% = FNclpcfwrite(pins%, address%, value% + 4)
released% = FNclpcfwrite(pins%, address%, value%)
IF status% THEN =status%
=released%
