// SPDX-License-Identifier: MIT
#ifndef CRISPLIB_ARDUINO_NEC_SENDER_H
#define CRISPLIB_ARDUINO_NEC_SENDER_H

#include <Arduino.h>

#if defined(__AVR_ATmega328P__) && F_CPU == 16000000UL
extern "C" {
#include "crisp/uno_kit_infrared_tx.h"
}

namespace Crisp {

// D3 is OC2B. The return statuses match the native Uno sender.
class NecSender {
public:
    int send(uint16_t address, uint8_t command, bool extended = false) {
        return clirnecsend(address & 255, address >> 8, command, extended);
    }
    int sendRepeat() { return clirnecsendrepeat(); }
};

} // namespace Crisp
#endif
#endif
