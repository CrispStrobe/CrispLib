REM SPDX-License-Identifier: MIT
REM Requires spi-transfer.bas. Pass 127 as the receive pad for transmit-only use.
DEF FNclmatrixreg(pins%, reg%, octet%)
IF pins% < 0 OR pins% > &FFFFFFF OR reg% < 1 OR reg% > 15 OR octet% < 0 OR octet% > 255 THEN =-1
IF reg% = 13 OR reg% = 14 THEN =-1
IF (reg% = 10 AND octet% > 15) OR (reg% = 11 AND octet% > 7) THEN =-1
IF (reg% = 12 OR reg% = 15) AND octet% > 1 THEN =-1
=FNspiTransfer(pins%, &1000000 + reg% * 256 + octet%)

DEF FNclmatrixinit(pins%, intensity%)
LOCAL status%, row%
IF intensity% < 0 OR intensity% > 15 THEN =-1
status% = FNclmatrixreg(pins%, 12, 0)
IF status% THEN =status%
status% = FNclmatrixreg(pins%, 15, 0)
IF status% THEN =status%
status% = FNclmatrixreg(pins%, 9, 0)
IF status% THEN =status%
status% = FNclmatrixreg(pins%, 11, 7)
IF status% THEN =status%
status% = FNclmatrixreg(pins%, 10, intensity%)
IF status% THEN =status%
FOR row% = 1 TO 8
    status% = FNclmatrixreg(pins%, row%, 0)
    IF status% THEN =status%
NEXT row%
=FNclmatrixreg(pins%, 12, 1)
