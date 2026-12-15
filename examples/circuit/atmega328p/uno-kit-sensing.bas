10 REM SPDX-License-Identifier: MIT
20 IF FNCircuitDht11Begin(7) <> 0 OR FNCircuitHcsr04Begin(2, 3) <> 0 THEN PRINT "Sensor setup failed": END
30 ignored% = FNCircuitKitWait(2100)
40 status% = FNCircuitDht11Read
50 IF status% = 0 THEN PRINT "DHT11 tenths C/RH: "; FNCircuitDht11Temperature; "/"; FNCircuitDht11Humidity ELSE PRINT "DHT11 error: "; status%
60 distance% = FNCircuitHcsr04Millimeters
70 IF distance% >= 0 THEN PRINT "Sonar mm: "; distance% ELSE PRINT "Sonar error: "; distance%
80 GOTO 30
