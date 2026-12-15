#include <CrispSound.h>

// Four-pin kit module: AO to A0, DO to D3, 5 V and a shared GND.
Crisp::Sound sound(A0, 3);
bool ready = false;

void setup() {
    Serial.begin(115200);
    pinMode(LED_BUILTIN, OUTPUT);
    ready = sound.begin(16, 64, 16);
    if (!ready) Serial.println(F("Sound setup failed"));
}

void loop() {
    if (!ready) return;
    const int event = sound.sample();
    const int comparator = sound.comparator();
    digitalWrite(LED_BUILTIN, comparator == 1 ? HIGH : LOW);
    if (event > CRISP_SOUND_WAIT) {
        // Throttle routine output to leave more time for sampling.
        static unsigned long reportTime;
        const unsigned long now = millis();
        if (event != CRISP_SOUND_WINDOW || now - reportTime >= 100) {
            reportTime = now;
            Serial.print(F("peak ADC counts: "));
            Serial.print(sound.peak());
            Serial.print(F(" | AO alarm: "));
            Serial.print(sound.active());
            Serial.print(F(" | DO: "));
            Serial.println(comparator);
        }
    }
}
