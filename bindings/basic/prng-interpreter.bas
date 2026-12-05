REM SPDX-License-Identifier: MIT
DEF FNclprngnext(state)
LOCAL s%,r%
IF state<1 OR state>30268 THEN =0
IF state<>INT(state) THEN =0
s%=state
SYS "cl_basic_sys_prng_next",s% TO r%
=r%
