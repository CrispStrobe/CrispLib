// SPDX-License-Identifier: MIT
#include <CrispTimedOutputs.h>

Crisp::ActiveBuzzer beep(6);
Crisp::PassiveBuzzer note(5);
Crisp::Relay relay(8);
bool ready;
bool secondPhase;
unsigned long started;

void setup() {
    ready = beep.begin() && note.begin() && relay.begin();
    if (!ready) return;
    started = millis();
    beep.pulse(150);
    relay.pulse(800);
}

void loop() {
    if (!ready) return;
    beep.update();
    note.update();
    relay.update();
    if (!secondPhase && millis() - started >= 300) {
        secondPhase = true;
        relay.cancel();
        note.start(1000, 250);
    }
}
