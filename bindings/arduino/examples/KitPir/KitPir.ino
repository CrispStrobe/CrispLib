#include <CrispPir.h>

Crisp::Pir pir(7);

void setup() {
    Serial.begin(115200);
    digitalWrite(LED_BUILTIN, LOW);
    pinMode(LED_BUILTIN, OUTPUT);
    if (pir.begin()) Serial.println(F("PIR warming up for 60 seconds"));
}

void loop() {
    static bool reportedReady = false;
    const int event = pir.update();
    digitalWrite(LED_BUILTIN, pir.motion() ? HIGH : LOW);
    if (pir.ready() && !reportedReady) {
        Serial.println(F("PIR ready"));
        reportedReady = true;
    }
    if (event == CRISP_PIR_MOTION_START) Serial.println(F("Motion start"));
    if (event == CRISP_PIR_MOTION_END) Serial.println(F("Motion end"));
    delay(10);
}
