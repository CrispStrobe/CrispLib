10 REM SPDX-License-Identifier: MIT
20 IF FNCircuitSoundBegin(0, 3, 1) <> 0 OR FNCircuitSoundWindow(16, 64, 16) <> 0 THEN PRINT "Sound setup failed": END
30 event% = FNCircuitSoundPoll
40 IF event% < 0 THEN PRINT "ADC error "; event%: END
50 IF event% > 0 THEN PRINT event%; " "; FNCircuitSoundPeak; " "; FNCircuitSoundActive; " "; FNCircuitSoundComparator
60 GOTO 30
