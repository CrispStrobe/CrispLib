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
