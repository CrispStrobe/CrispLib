#include <CrispNecReceiver.h>

// Move the kit receiver's DATA wire from D11 to D2.
Crisp::NecReceiver receiver(2);

void setup() {
    Serial.begin(115200);
    if (!receiver.begin()) Serial.println(F("Use an interrupt pin (D2 or D3 on Uno R3)"));
}

void loop() {
    crisp_ir_nec_frame frame;
    const int result = receiver.read(frame);
    if (result <= CRISP_IR_NEC_NONE) return;

    const char *label = crisp_ir_elegoo_button(&frame);
    if (label) {
        Serial.print(label);
    } else {
        Serial.print(F("Address 0x"));
        Serial.print(frame.address, HEX);
        Serial.print(F(" command 0x"));
        Serial.print(frame.command, HEX);
    }
    if (result == CRISP_IR_NEC_REPEAT) Serial.print(F(" (repeat)"));
    Serial.println();
}
