REM SPDX-License-Identifier: MIT
DEF FNclprngnext(state)
IF state<1 OR state>30268 THEN =0
IF state<>INT(state) THEN =0
=171*state MOD 30269
