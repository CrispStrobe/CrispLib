REM SPDX-License-Identifier: MIT
DEF FNcldebounce(state%, level%, samples%)
LOCAL stable%, count%
IF samples% < 1 OR samples% > 255 THEN =-1
IF state% < 0 OR state% >= samples% * 2 THEN =-1
IF level% <> 0 AND level% <> 1 THEN =-1
stable% = state% MOD 2
IF level% = stable% THEN =stable%
count% = state% DIV 2 + 1
IF count% = samples% THEN =level%
=count% * 2 + stable%
