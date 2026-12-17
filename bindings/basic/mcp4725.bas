REM SPDX-License-Identifier: MIT
REM Requires i2c-transfer.bas.
REM Use FNCircuitDacWrite(scl%, sda%, address%, code%) in Circuit programs.
REM These transport helpers take packed pins from SCL * 128 + SDA.
REM The address is unshifted and 7-bit. The DAC code ranges from 0 to 4095.
REM A successful write sets VOUT immediately. DacRead returns the code, or a negative error.
DEF FNcldacwrite(pins%, address%, code%)
IF address% < &60 OR address% > &67 OR code% < 0 OR code% > 4095 THEN =-1
=FNcli2cx(pins%, address%, 2, 0, code% DIV 256, code% MOD 256)

DEF FNcldacread(pins%, address%)
LOCAL status%
IF address% < &60 OR address% > &67 THEN =-1
status% = FNcli2cx(pins%, address%, 0, 3, 0, 0)
IF status% THEN =status%
=FNserialByte(1) * 16 + FNserialByte(2) DIV 16
