#include <Arduino.h>

constexpr uint8_t activeBuzzer = 6;
constexpr uint8_t passiveBuzzer = 5;
constexpr uint8_t relayDriver = 8; // Active-high transistor input, with an external pull-down.

void setup() {
    const uint8_t outputs[] = {activeBuzzer, passiveBuzzer, relayDriver};
    for (uint8_t pin : outputs) {
        digitalWrite(pin, LOW);
        pinMode(pin, OUTPUT);
    }
    digitalWrite(activeBuzzer, HIGH);
    delay(40);
    digitalWrite(activeBuzzer, LOW);
    tone(passiveBuzzer, 1000, 60);
    delay(70);
    noTone(passiveBuzzer);
    digitalWrite(relayDriver, HIGH);
    delay(50);
    digitalWrite(relayDriver, LOW);
}

void loop() {}
