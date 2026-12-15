#include <CrispLib.h>

// Set true for the receiving Uno. Both nodes use the same address and channel.
constexpr bool receiver = false;
const uint8_t address[5] = {0xa1, 0xb2, 0xc3, 0xd4, 0xe5};
Crisp::RF24 radio(9, 10);
bool ready = false;

void setup() {
    Serial.begin(9600);
    ready = radio.begin(76, address) && radio.setAutoAck() && (!receiver || radio.listen());
}

void loop() {
    if (!ready) return;
    if (receiver) {
        int received = radio.readByte();
        if (received >= 0) Serial.println(received);
    } else {
        if (radio.send(uint8_t(14))) Serial.println("Acknowledged 14");
        else Serial.println("Send failed");
        delay(100);
    }
}
