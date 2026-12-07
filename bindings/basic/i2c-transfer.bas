REM SPDX-License-Identifier: MIT
REM Combined I2C bus uses SCL * 128 + SDA.
DEF FNcli2cx(pins%, address%, writes%, reads%, first%, second%)
IF pins% < 0 OR pins% > 16383 OR address% < 8 OR address% > 119 THEN =-1
IF writes% < 0 OR writes% > 2 OR reads% < 0 OR reads% > 15 OR writes% + reads% = 0 THEN =-1
IF first% < 0 OR first% > 255 OR second% < 0 OR second% > 255 THEN =-1
IF (writes% = 0 AND first% <> 0) OR (writes% < 2 AND second% <> 0) THEN =-1
=FNi2cTransfer(pins%, (address% * 64 + writes% * 16 + reads%) * 65536 + first% * 256 + second%)
