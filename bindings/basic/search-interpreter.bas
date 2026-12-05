64500 REM C-backed Linux x86-64 BBCSDL SYS provider. SPDX-License-Identifier: MIT
64510 SYS "cl_basic_sys_search_mid",cllo%,clhi% TO clmid%
64520 RETURN
64600 SYS "cl_basic_sys_search_step",cllo%,clhi%,clsample%,clkey% TO clnext%
64610 IF clnext%<0 THEN cllo%= -clnext% ELSE clhi%=clnext%
64620 RETURN
