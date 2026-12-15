// SPDX-License-Identifier: MIT
#ifndef CRISP_ARDUINO_MFRC522_H
#define CRISP_ARDUINO_MFRC522_H

#include <Arduino.h>
#include <SPI.h>

extern "C" {
#include "crisp/mfrc522.h"
}

namespace Crisp {

class MFRC522 {
public:
    explicit MFRC522(uint8_t select, uint8_t reset = 9, SPIClass &spi = SPI)
        : select_(select), reset_(reset), spi_(spi) {}
    MFRC522(const MFRC522 &) = delete;
    MFRC522 &operator=(const MFRC522 &) = delete;

    int begin() {
        digitalWrite(select_, HIGH);
        pinMode(select_, OUTPUT);
        digitalWrite(reset_, LOW);
        pinMode(reset_, OUTPUT);
        delay(1);
        digitalWrite(reset_, HIGH);
        spi_.begin();
        return crisp_mfrc522_init(&reader_);
    }

    int poll(crisp_mfrc522_tag &tag) { return crisp_mfrc522_poll(&reader_, &tag); }
    uint8_t version() const { return reader_.version; }

private:
    static int transfer(void *context, const unsigned char *tx, unsigned char *rx, int size) {
        auto &device = *static_cast<MFRC522 *>(context);
        device.spi_.beginTransaction(SPISettings(4000000, MSBFIRST, SPI_MODE0));
        digitalWrite(device.select_, LOW);
        for (int i = 0; i < size; ++i) {
            uint8_t received = device.spi_.transfer(tx[i]);
            if (rx) rx[i] = received;
        }
        digitalWrite(device.select_, HIGH);
        device.spi_.endTransaction();
        return 0;
    }

    static void delayUs(void *, unsigned int us) { delayMicroseconds(us); }

    uint8_t select_, reset_;
    SPIClass &spi_;
    crisp_mfrc522 reader_ = {{this, transfer}, delayUs, 0};
};

} // namespace Crisp

#endif
