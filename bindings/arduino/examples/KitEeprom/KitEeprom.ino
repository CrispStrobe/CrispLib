#include <Arduino.h>
#include <EEPROM.h>

// This demonstration reserves the last EEPROM byte for a demo marker.
constexpr uint8_t marker = 7;

void setup() {
    Serial.begin(9600);
    const int address = EEPROM.length() - 1;
    Serial.print(F("Before: "));
    Serial.println(EEPROM.read(address));
    EEPROM.update(address, marker);
    Serial.print(F("After: "));
    Serial.println(EEPROM.read(address));
}

void loop() {}
