5 REM SPDX-License-Identifier: MIT
10 scl% = 6: sda% = 7
15 REM TCS34725 color
20 status% = FNCircuitTcs34725Begin(scl%, sda%, 41)
25 IF status% <> 0 THEN 900
30 status% = FNCircuitTcs34725Sample(scl%, sda%, 41)
35 IF status% <> 0 THEN 900
40 IF FNCircuitTcs34725ClearByte(1) <> 195 THEN 920
45 REM INA219 shunt current
50 status% = FNCircuitIna219Begin(scl%, sda%, 64)
55 IF status% <> 0 THEN 900
60 status% = FNCircuitIna219Sample(scl%, sda%, 64)
65 IF status% <> 0 THEN 900
70 IF FNCircuitIna219ShuntByte(1) <> 251 THEN 920
75 REM MPU6050 acceleration
80 status% = FNCircuitMpu6050Begin(scl%, sda%, 104)
85 IF status% <> 0 THEN 900
90 status% = FNCircuitMpu6050Sample(scl%, sda%, 104)
95 IF status% <> 0 THEN 900
100 IF FNCircuitMpu6050AccelYByte(1) <> 224 THEN 920
105 REM VEML7700 ambient light
110 status% = FNCircuitVeml7700Begin(scl%, sda%, 16)
115 IF status% <> 0 THEN 900
120 status% = FNCircuitVeml7700Sample(scl%, sda%, 16)
125 IF status% <> 0 THEN 900
130 IF FNCircuitVeml7700AmbientByte(1) <> 156 THEN 920
135 REM SGP30 raw hydrogen
140 status% = FNCircuitSgp30Sample(scl%, sda%, 88)
145 IF status% <> 0 THEN 900
150 IF FNCircuitSgp30HydrogenByte(1) <> 38 THEN 920
155 IF FNCircuitMpu6050Sample(scl%, sda%, 105) <> -3 THEN 920
160 IF FNCircuitMpu6050AccelYByte(0) <> -1 THEN 920
165 PRINT "SENSOR OK"
170 END
900 IF status% = -7 THEN 930
901 IF status% = -8 THEN 932
902 IF status% = -9 THEN 934
920 PRINT "SENSOR ERROR"
921 END
930 PRINT "SENSOR ID"
931 END
932 PRINT "SENSOR READY"
933 END
934 PRINT "SENSOR CRC"
935 END
