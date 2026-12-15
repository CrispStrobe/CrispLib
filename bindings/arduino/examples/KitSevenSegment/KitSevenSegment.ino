#include <CrispLib.h>

// 74HC595 SER, SHCP and STCP. Connect Q0..Q7 to A..G,DP through resistors.
Crisp::ShiftRegister595 segments(8, 10, 9);
const uint8_t digitPins[] = {2, 3, 4, 5};
// Each digit pin drives a low-side transistor for one common cathode.
Crisp::SevenSegment4 display(segments, digitPins);

void setup() {
    display.begin();
    display.brightness(80);
}

void loop() {
    display.refresh();
    static unsigned long updated = 0;
    const unsigned long now = millis();
    if (now - updated >= 100) {
        updated = now;
        display.setNumber((now / 100) % 10000, 1);
    }
}
