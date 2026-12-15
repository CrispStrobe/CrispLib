#include <CrispLib.h>

// Set true on the receiving Uno. Both nodes use channel 76 and the same address.
constexpr bool receiver = false;
const uint8_t address[5] = {0xa1, 0xb2, 0xc3, 0xd4, 0xe5};
Crisp::RF24 radio(9, 10);
uint8_t packet[32];
uint8_t size = 1;
bool ready;

void setup() {
    Serial.begin(9600);
    ready = radio.begin(76, address) && radio.setAutoAck() &&
        radio.setDynamicPayloads() && (!receiver || radio.listen());
    if (!ready) Serial.println("Radio setup failed");
}

void loop() {
    if (!ready) return;
    if (receiver) {
        int length = radio.receivePacket(packet, sizeof(packet));
        if (length > 0) {
            Serial.print(length);
            Serial.print(' ');
            Serial.print(packet[0]);
            Serial.print(' ');
            Serial.println(packet[length - 1]);
        } else if (length < 0) {
            Serial.println(length);
        }
    } else {
        for (uint8_t i = 0; i < size; ++i) packet[i] = size == 1 ? 14 : 71 + i;
        if (radio.send(packet, size)) {
            Serial.println(size);
            size = 33 - size;
        } else {
            Serial.println("Send failed");
        }
        delay(100);
    }
}
