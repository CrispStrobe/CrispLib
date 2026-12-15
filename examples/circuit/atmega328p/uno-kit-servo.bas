REM SPDX-License-Identifier: MIT
REM Signal on D9. Use the servo's rated external supply and common ground.
state% = FNCircuitSg90Attach(9, 1100, 1900)
IF state% < 0 THEN PRINT "Servo setup failed "; state% : END
state% = FNCircuitSg90Wait(120)
IF state% = 0 THEN state% = FNCircuitSg90Angle(45)
IF state% = 0 THEN state% = FNCircuitSg90Wait(120)
IF state% = 0 THEN state% = FNCircuitSg90Pulse(1700)
IF state% = 0 THEN state% = FNCircuitSg90Wait(160)
IF state% = 0 THEN PRINT "Servo pulse "; FNCircuitSg90Read
ignored% = FNCircuitSg90Detach
ignored% = FNCircuitSg90Wait(60)
IF state% = 0 THEN PRINT "Servo stopped" ELSE PRINT "Servo error "; state%
END
