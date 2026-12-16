// SPDX-License-Identifier: MIT
// Interoperability oracle. Build with the separately installed RF24 1.4.8.
#include <RF24.h>

RF24 radio(9, 10);
constexpr bool receiver = true;
const uint8_t parent[] = {0x13, 0x33, 0x44, 0x55};
const uint8_t target[] = {0x42, 0x33, 0x44, 0x55};
const uint8_t reply[] = {42, 43, 44};
bool ready;

void setup() {
    Serial.begin(9600);
    ready = radio.begin();
    if (!ready) {
        Serial.println("RF24 setup failed");
        return;
    }
    radio.setAddressWidth(4);
    radio.setChannel(42);
    radio.setDataRate(RF24_2MBPS);
    radio.setAutoAck(true);
    radio.enableDynamicPayloads();
    radio.enableAckPayload();
    radio.enableDynamicAck();
    if (!receiver) {
        radio.openWritingPipe(target);
        const uint8_t one = 14, broadcast = 15, queued[] = {16, 17};
        uint8_t response[3];
        if (!radio.write(&one, 1) || !radio.available() || radio.getDynamicPayloadSize() != sizeof(response)) {
            Serial.println("ACK payload failed");
            return;
        }
        radio.read(response, sizeof(response));
        if (response[0] != 42 || response[1] != 43 || response[2] != 44) {
            Serial.println("Wrong ACK payload");
            return;
        }
        Serial.println("ACK 42 43 44");
        if (!radio.write(&broadcast, 1, true)) {
            Serial.println("NO_ACK send failed");
            return;
        }
        Serial.println("NO_ACK 15");
        radio.startFastWrite(queued, sizeof(queued), false);
        if (!radio.txStandBy(100)) {
            Serial.println("FIFO send failed");
            return;
        }
        Serial.println("FIFO 16 17");
        return;
    }
    radio.closeReadingPipe(0);
    radio.openReadingPipe(1, parent);
    radio.openReadingPipe(2, target);
    radio.startListening();
    radio.writeAckPayload(2, reply, sizeof(reply));
}

void loop() {
    uint8_t pipe;
    if (!receiver || !ready || !radio.available(&pipe)) return;
    uint8_t payload[32];
    const uint8_t size = radio.getDynamicPayloadSize();
    if (size == 0 || size > sizeof(payload)) return;
    radio.read(payload, size);
    Serial.print(pipe);
    for (uint8_t i = 0; i < size; ++i) {
        Serial.print(' ');
        Serial.print(payload[i]);
    }
    Serial.println();
}
