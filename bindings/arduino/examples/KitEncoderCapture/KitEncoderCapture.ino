// SPDX-License-Identifier: MIT
#include <CrispInterruptEncoder.h>

// Move CLK/DT to the Uno's external interrupt pins for this sketch.
Crisp::InterruptEncoder encoder(2, 3);
const uint8_t switchPin = 4;
bool ready, pressed, candidate;
unsigned long changed;
long previous;

void setup() {
    Serial.begin(9600);
    pinMode(switchPin, INPUT_PULLUP);
    pressed = candidate = digitalRead(switchPin) == LOW;
    ready = encoder.begin(4);
    if (ready) Serial.println(F("Encoder ready"));
}

void loop() {
    if (!ready) return;
    const long position = encoder.position();
    if (position != previous) {
        previous = position;
        Serial.print(F("Position "));
        Serial.println(position);
    }
    const bool sample = digitalRead(switchPin) == LOW;
    const unsigned long now = millis();
    if (sample != candidate) {
        candidate = sample;
        changed = now;
    } else if (sample != pressed && now - changed >= 20) {
        pressed = sample;
        Serial.println(pressed ? F("Pressed") : F("Released"));
    }
    delay(5); // The interrupts count edges between foreground reads.
}
