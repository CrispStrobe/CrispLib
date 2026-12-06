REM SPDX-License-Identifier: MIT
DEF FNclservoduty(pulse%)
IF pulse% <> 1 AND pulse% <> 2 THEN =-1
=pulse% * 5
DEF FNclservo(pin%, pulse%, frames%)
LOCAL duty%
duty%=FNclservoduty(pulse%)
IF duty% < 0 OR frames% < 1 OR frames% > 1638 THEN =-1
PROCclpwm(pin%, duty%, 20, frames%)
=0
