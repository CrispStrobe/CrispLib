REM SPDX-License-Identifier: MIT
DEF FNclspipins(clk%, mosi%, cs%, miso%)
IF clk% < 0 OR clk% >= 127 OR mosi% < 0 OR mosi% >= 127 OR cs% < 0 OR cs% >= 127 OR miso% < 0 OR miso% > 127 THEN =-1
IF clk% = mosi% OR clk% = cs% OR mosi% = cs% OR miso% = clk% OR miso% = mosi% OR miso% = cs% THEN =-1
=((clk% * 128 + mosi%) * 128 + cs%) * 128 + miso%
