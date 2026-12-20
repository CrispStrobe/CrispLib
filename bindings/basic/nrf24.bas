REM SPDX-License-Identifier: MIT
REM Requires spi-transfer.bas and a wired MISO pad.
DEF FNclnrfwritereg(pins%, reg%, octet%)
IF pins% < 0 OR pins% > &FFFFFFF OR pins% MOD 128 = 127 THEN =-1
IF reg% < 0 OR reg% > 31 OR octet% < 0 OR octet% > 255 THEN =-1
=FNspiTransfer(pins%, &1000000 + (32 + reg%) * 256 + octet%)

DEF FNclnrfreadreg(pins%, reg%)
LOCAL status%
IF pins% < 0 OR pins% > &FFFFFFF OR pins% MOD 128 = 127 THEN =-1
IF reg% < 0 OR reg% > 31 THEN =-1
status% = FNspiTransfer(pins%, &1000000 + reg% * 256 + 255)
IF status% THEN =status%
=FNserialByte(1)

DEF FNclnrfbegin(pins%, ce%, channel%, payload%)
LOCAL status%
IF pins% < 0 OR pins% > &FFFFFFF OR pins% MOD 128 = 127 THEN =-1
IF ce% < 0 OR ce% > 126 OR channel% < 0 OR channel% > 125 THEN =-1
IF payload% < 1 OR payload% > 2 THEN =-1
clNrfReady% = 0
clNrfCe% = ce%
clNrfConfig% = 10
clNrfWidth% = payload%
PROCpinMode(ce%, "output")
PROCdigitalWrite(ce%, 0)
status% = FNclnrfwritereg(pins%, 3, 3)
IF status% THEN =status%
status% = FNclnrfwritereg(pins%, 4, 21)
IF status% THEN =status%
status% = FNclnrfwritereg(pins%, 5, channel%)
IF status% THEN =status%
status% = FNclnrfwritereg(pins%, 6, 14)
IF status% THEN =status%
status% = FNclnrfwritereg(pins%, 1, 63)
IF status% THEN =status%
status% = FNclnrfwritereg(pins%, 2, 3)
IF status% THEN =status%
status% = FNclnrfwritereg(pins%, 17, payload%)
IF status% THEN =status%
status% = FNclnrfwritereg(pins%, 28, 0)
IF status% THEN =status%
status% = FNclnrfwritereg(pins%, 29, 1)
IF status% THEN =status%
status% = FNclnrfwritereg(pins%, 7, 112)
IF status% THEN =status%
status% = FNspiTransfer(pins%, &1000000 + &E1 * 256 + 255)
IF status% THEN =status%
status% = FNspiTransfer(pins%, &1000000 + &E2 * 256 + 255)
IF status% THEN =status%
status% = FNclnrfwritereg(pins%, 0, clNrfConfig%)
IF status% THEN =status%
PROCdelay(2)
clNrfReady% = 1
=0

DEF FNclnrfchannel(pins%, channel%)
IF clNrfReady% = 0 OR channel% < 0 OR channel% > 125 THEN =-1
=FNclnrfwritereg(pins%, 5, channel%)

DEF FNclnrflisten(pins%, enabled%)
LOCAL status%
IF clNrfReady% = 0 OR enabled% < 0 OR enabled% > 1 THEN =-1
IF enabled% THEN
    clNrfConfig% = clNrfConfig% OR 3
    status% = FNclnrfwritereg(pins%, 0, clNrfConfig%)
    IF status% THEN =status%
    status% = FNclnrfwritereg(pins%, 7, 112)
    IF status% THEN =status%
    PROCdigitalWrite(clNrfCe%, 1)
    PROCdelay(1)
    =0
ENDIF
PROCdigitalWrite(clNrfCe%, 0)
clNrfConfig% = clNrfConfig% AND &FE
=FNclnrfwritereg(pins%, 0, clNrfConfig%)

DEF FNclnrfsend(pins%, octet%, noack%)
LOCAL status%, cmd%, reg%, elapsed%
IF clNrfReady% = 0 OR octet% < 0 OR octet% > 255 OR noack% < 0 OR noack% > 1 THEN =-1
PROCdigitalWrite(clNrfCe%, 0)
clNrfConfig% = (clNrfConfig% OR 2) AND &FE
status% = FNclnrfwritereg(pins%, 0, clNrfConfig%)
IF status% THEN =status%
status% = FNclnrfwritereg(pins%, 7, 112)
IF status% THEN =status%
IF noack% THEN cmd% = &B0 ELSE cmd% = &A0
IF clNrfWidth% = 1 THEN
    status% = FNspiTransfer(pins%, &1000000 + cmd% * 256 + octet%)
ELSE
    status% = FNspiTransfer(pins%, cmd% * 256 + octet%)
ENDIF
IF status% THEN =status%
PROCdigitalWrite(clNrfCe%, 1)
PROCdelay(1)
PROCdigitalWrite(clNrfCe%, 0)
FOR elapsed% = 0 TO 16
    reg% = FNclnrfreadreg(pins%, 7)
    IF reg% < 0 THEN =reg%
    IF (reg% AND 16) <> 0 THEN
        status% = FNclnrfwritereg(pins%, 7, 16)
        IF status% THEN =status%
        status% = FNspiTransfer(pins%, &1000000 + &E1 * 256 + 255)
        IF status% THEN =status%
        =-2
    ENDIF
    IF (reg% AND 32) <> 0 THEN =FNclnrfwritereg(pins%, 7, 32)
    IF elapsed% < 16 THEN PROCdelay(1)
NEXT elapsed%
status% = FNspiTransfer(pins%, &1000000 + &E1 * 256 + 255)
IF status% THEN =status%
=-1

DEF FNclnrfavailable(pins%)
LOCAL fifo%
IF clNrfReady% = 0 THEN =-1
fifo% = FNclnrfreadreg(pins%, 23)
IF fifo% < 0 THEN =fifo%
IF (fifo% AND 1) = 0 THEN =1
=0

DEF FNclnrfread(pins%)
LOCAL avail%, status%, octet%
IF clNrfReady% = 0 THEN =-1
avail% = FNclnrfavailable(pins%)
IF avail% <= 0 THEN =-1
IF clNrfWidth% = 1 THEN
    status% = FNspiTransfer(pins%, &1000000 + &61 * 256 + 255)
ELSE
    status% = FNspiTransfer(pins%, &FF0000 + &61 * 256 + 255)
ENDIF
IF status% THEN =status%
octet% = FNserialByte(1)
status% = FNclnrfwritereg(pins%, 7, 64)
IF status% THEN =status%
=octet%

DEF FNclnrfcarrier(pins%)
LOCAL rpd%
IF clNrfReady% = 0 THEN =-1
rpd% = FNclnrfreadreg(pins%, 9)
IF rpd% < 0 THEN =rpd%
=rpd% AND 1
