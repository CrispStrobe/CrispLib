// SPDX-License-Identifier: MIT
#include <CrispRgbLed.h>

Crisp::RgbLed led;
bool ready;

void setup() {
    // ELEGOO lesson 2.2 uses a common-cathode LED and one 220 ohm resistor per color.
    ready = led.begin(6, 5, 3, Crisp::RgbLed::CommonCathode);
}

void loop() {
    if (!ready) return;
    led.setBrightness(255);
    led.write(64, 128, 255);
    delay(1000);
    led.setBrightness(128);
    delay(1000);
    led.clear();
    delay(1000);
}
