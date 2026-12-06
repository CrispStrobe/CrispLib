REM SPDX-License-Identifier: MIT
DEF FNclangle(pins%, selector%)
LOCAL reg%, count%, status%
IF selector% < 0 OR selector% > 4 THEN =-1
count%=2
CASE selector% OF
WHEN 0: reg%=&0C
WHEN 1: reg%=&0E
WHEN 2: reg%=&0B: count%=1
WHEN 3: reg%=&1A: count%=1
WHEN 4: reg%=&1B
ENDCASE
status%=FNcli2cx(pins%, &36, 1, count%, reg%, 0)
IF status% <> 0 THEN =status%
IF count%=1 THEN =FNserialByte(0)
=(FNserialByte(0) AND 15)*256+FNserialByte(1)
