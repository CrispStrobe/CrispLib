// SPDX-License-Identifier: MIT
#include <CrispAnalogSensors.h>

Crisp::Photoresistor light(A0);
Crisp::WaterLevel water(A1);
bool ready;

void setup() {
    Serial.begin(9600);
    // Replace these illustrative pairs with (ADC, lux) and (ADC, mm) from your bench.
    ready = light.calibrate({100, 0}, {300, 100}, {700, 1100}) &&
            water.calibrate({80, 0}, {210, 20}, {440, 40});
    if (!ready) Serial.println(F("Invalid calibration"));
}

void loop() {
    if (!ready) return;
    const int lightCode = light.raw();
    const int waterCode = water.raw();
    Serial.print(lightCode);
    Serial.print(' ');
    Serial.println(waterCode);
    Serial.print(light.lux(lightCode));
    Serial.print(' ');
    Serial.println(water.millimeters(waterCode));
    delay(500);
}
