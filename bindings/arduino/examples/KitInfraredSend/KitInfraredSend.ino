#include <CrispNecSender.h>

Crisp::NecSender sender;

void setup() {
    Serial.begin(9600);
    int status = sender.send(0x00, 0x45);
    if (!status) {
        delay(43);
        status = sender.sendRepeat();
    }
    if (!status) {
        delay(100);
        status = sender.send(0x1234, 0xa5, true);
    }
    Serial.println(status);
}

void loop() {}
