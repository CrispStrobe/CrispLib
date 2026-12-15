// SPDX-License-Identifier: MIT
#include <Arduino.h>
#include <CrispEeprom.h>

void setup() {
    Serial.begin(9600);
    const uint8_t settings[] = {18, 42, 63};
    uint8_t saved[sizeof settings];
    const int address = 32; // Use an address reserved for your application.
    int completed = 0;
    const int changed = Crisp::UnoEeprom::update(address, settings, sizeof settings, &completed);
    if (changed < 0 || Crisp::UnoEeprom::read(address, saved, sizeof saved) < 0) {
        Serial.print(F("Block error after "));
        Serial.print(completed);
        Serial.println(F(" bytes"));
        return;
    }
    Serial.print(F("Bytes programmed: "));
    Serial.println(changed);
    for (uint8_t value : saved) Serial.println(value);
}

void loop() {}
