REM SPDX-License-Identifier: MIT
REM Requires i2c-transfer.bas.
DEF FNcldacwrite(pins%, address%, code%)
IF address% < &60 OR address% > &67 OR code% < 0 OR code% > 4095 THEN =-1
=FNcli2cx(pins%, address%, 2, 0, code% DIV 256, code% MOD 256)

DEF FNcldacread(pins%, address%)
LOCAL status%
IF address% < &60 OR address% > &67 THEN =-1
status% = FNcli2cx(pins%, address%, 0, 3, 0, 0)
IF status% THEN =status%
=FNserialByte(1) * 16 + FNserialByte(2) DIV 16
