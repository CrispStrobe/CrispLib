10 REM SPDX-License-Identifier: MIT
20 REM Replace the example ADC and reference pairs with your own readings.
30 IF FNCircuitAnalogBegin <> 0 THEN PRINT "ADC setup failed": END
40 IF FNCircuitLightCalibrate(100, 0, 300, 100, 700, 1100) <> 0 THEN PRINT "Light calibration failed": END
50 IF FNCircuitWaterCalibrate(80, 0, 210, 20, 440, 40) <> 0 THEN PRINT "Water calibration failed": END
60 light% = FNCircuitAnalogRead(0)
70 water% = FNCircuitAnalogRead(1)
80 IF light% < 0 OR water% < 0 THEN PRINT "ADC read failed": END
90 PRINT light%; " "; water%
100 PRINT FNCircuitLightLux(light%); " "; FNCircuitWaterDepth(water%)
110 ignored% = FNCircuitKitWait(500)
120 GOTO 60
