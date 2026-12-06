REM SPDX-License-Identifier: MIT
REM Requires spi-transfer.bas and a wired MISO pad.
DEF FNcladcread(pins%, channel%, single%)
LOCAL status%
IF pins% < 0 OR pins% > &FFFFFFF OR pins% MOD 128 = 127 THEN =-1
IF channel% < 0 OR channel% > 7 OR single% < 0 OR single% > 1 THEN =-1
status% = FNspiTransfer(pins%, 256 + single% * 128 + channel% * 16)
IF status% THEN =status%
=(FNserialByte(1) AND 3) * 256 + FNserialByte(2)
