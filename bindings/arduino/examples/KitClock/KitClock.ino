#include <CrispLib.h>

Crisp::DS1307 clockChip;

void setup() {
    Serial.begin(9600);
    if (!clockChip.begin()) {
        Serial.println(F("DS1307 missing. Check SDA, SCL, power and ground."));
        return;
    }
    if (clockChip.isRunning() == 0) {
        // Set to the local date and time before the first upload. Sunday = 1.
        clockChip.adjust({2026, 12, 15, 12, 0, 0, 3});
    }
}

void loop() {
    Crisp::DateTime time;
    if (clockChip.now(time)) {
        Serial.print(time.hour);
        Serial.print(':');
        Serial.print(time.minute);
        Serial.print(':');
        Serial.println(time.second);
    }
    delay(1000);
}
