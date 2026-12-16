#include <CrispLib.h>

// Use true on the receiver. Both nodes use four-byte addresses.
constexpr bool receiver = false;
constexpr uint8_t parent[4] = {0x13, 0x33, 0x44, 0x55};
constexpr uint8_t destination[4] = {0x42, 0x33, 0x44, 0x55};
Crisp::RF24 radio(9, 10);
bool ready;

void setup() {
    Serial.begin(9600);
    ready = radio.begin() && radio.setAddressWidth(4) && radio.setChannel(42) &&
        radio.setDataRate(Crisp::RF24::Rate2Mbps) && radio.setPALevel(1) &&
        radio.setAckPayloads() && radio.setDynamicAck();
    if (ready && receiver) {
        const uint8_t reply[] = {42, 43, 44};
        ready = radio.closeReadingPipe(0) && radio.openReadingPipe(1, parent) &&
            radio.openReadingPipe(2, destination) && radio.startListening() &&
            radio.writeAckPayload(2, reply, sizeof(reply));
    } else if (ready) {
        ready = radio.openWritingPipe(destination);
    }
    if (!ready) {
        Serial.println("Setup failed");
        return;
    }
    if (receiver) return;

    const uint8_t acknowledged = 14, broadcast = 15, queued[] = {16, 17};
    uint8_t reply[32];
    if (!radio.send(acknowledged) || radio.receivePacket(reply, sizeof(reply)) != 3 ||
        reply[0] != 42 || reply[1] != 43 || reply[2] != 44) {
        Serial.println("ACK payload failed");
        return;
    }
    Serial.println("ACK 42 43 44");
    if (!radio.sendNoAck(&broadcast, 1)) {
        Serial.println("NO_ACK send failed");
        return;
    }
    Serial.println("NO_ACK 15");
    if (!radio.startFastWrite(queued, sizeof(queued), false) || !radio.txStandBy(100)) {
        Serial.println("FIFO send failed");
        return;
    }
    Serial.println("FIFO 16 17");
}

void loop() {
    if (!receiver || !ready) return;
    uint8_t packet[32], pipe;
    const int size = radio.receiveFrom(packet, sizeof(packet), &pipe);
    if (size <= 0) return;
    Serial.print(pipe);
    for (int i = 0; i < size; ++i) {
        Serial.print(' ');
        Serial.print(packet[i]);
    }
    Serial.println();
}
