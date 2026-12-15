#include <CrispLib.h>
#include <CrispMFRC522.h>

// Uno SPI pins are D11 MOSI, D12 MISO and D13 SCK.
Crisp::MFRC522 reader(10, 9); // SDA/SS, RST. Reader and signal levels are 3.3 V.
bool ready = false;

void setup() {
    Serial.begin(115200);
    const int status = reader.begin();
    ready = status == CRISP_MFRC522_OK;
    if (!ready) {
        Serial.print(F("Reader initialization failed: "));
        Serial.println(status);
        return;
    }
    Serial.println(F("Present one classroom tag."));
}

void loop() {
    if (!ready) return;
    crisp_mfrc522_tag tag;
    const int status = reader.poll(tag);
    if (status == CRISP_MFRC522_TAG) {
        Serial.print(F("UID"));
        for (uint8_t i = 0; i < tag.uid_length; ++i) {
            Serial.print(tag.uid[i] < 16 ? F(" 0") : F(" "));
            Serial.print(tag.uid[i], HEX);
        }
        Serial.print(F("  SAK 0x"));
        Serial.println(tag.sak, HEX);
    } else if (status == CRISP_MFRC522_COLLISION) {
        Serial.println(F("Tags collided. Present just one tag."));
    } else if (status < 0) {
        Serial.print(F("Read failed; remove and present the tag again: "));
        Serial.println(status);
    }
    delay(150);
}
