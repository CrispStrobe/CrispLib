10 REM SPDX-License-Identifier: MIT
20 IF FNCircuitBuzzerBegin(6, 1) <> 0 OR FNCircuitRelayBegin(8, 1) <> 0 THEN PRINT "Signal setup failed": END
30 ignored% = FNCircuitKitWait(20)
40 ignored% = FNCircuitBuzzerSet(1)
50 ignored% = FNCircuitKitWait(40)
60 ignored% = FNCircuitBuzzerSilence
70 IF FNCircuitBuzzerBegin(5, 1) <> 0 THEN PRINT "Tone setup failed": END
80 IF FNCircuitBuzzerTone(1000, 60) <> 0 THEN PRINT "Tone failed": END
90 IF FNCircuitRelayPulse(50) <> 0 THEN PRINT "Relay pulse failed": END
100 ignored% = FNCircuitKitWait(20)
110 ignored% = FNCircuitRelaySet(1)
120 ignored% = FNCircuitKitWait(30)
130 ignored% = FNCircuitRelaySet(0)
140 PRINT "Signals ready"
