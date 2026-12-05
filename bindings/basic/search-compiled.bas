64500 REM C-backed compiler provider. SPDX-License-Identifier: MIT
64510 clmid%=FNclsearchmid(cllo%,clhi%):RETURN
64600 clnext%=FNclsearchstep(cllo%,clhi%,clsample%,clkey%)
64610 IF clnext%<0 THEN cllo%= -clnext% ELSE clhi%=clnext%
64620 RETURN
