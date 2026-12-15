#include <CrispLib.h>

const uint8_t rows[] = {2, 3, 4, 5};
const uint8_t columns[] = {6, 7, 8, 9};
Crisp::Keypad4x4 keypad(rows, columns);
Crisp::RotaryEncoder encoder(10, 11);

void setup() {
    Serial.begin(115200);
    keypad.begin();
    encoder.begin();
}

void loop() {
    if (encoder.update()) Serial.println(encoder.position());
    if (keypad.update()) {
        char key = keypad.firstPressed();
        if (key) Serial.println(key);
    }
}
