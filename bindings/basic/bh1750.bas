REM SPDX-License-Identifier: MIT
DEF FNcllightstart(pins%, address%)
LOCAL status%
IF address% <> &23 AND address% <> &5C THEN =-1
status% = FNcli2cx(pins%, address%, 1, 0, &10, 0)
IF status% <> 0 THEN =status%
PROCdelay(180)
=0
DEF FNcllightlux(pins%, address%)
LOCAL status%
IF address% <> &23 AND address% <> &5C THEN =-1
status% = FNcli2cx(pins%, address%, 0, 2, 0, 0)
IF status% <> 0 THEN =status%
=((FNserialByte(0) * 256 + FNserialByte(1)) * 5 + 3) DIV 6
