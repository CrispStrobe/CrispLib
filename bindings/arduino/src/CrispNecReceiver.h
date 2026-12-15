// SPDX-License-Identifier: MIT
#ifndef CRISP_ARDUINO_NEC_RECEIVER_H
#define CRISP_ARDUINO_NEC_RECEIVER_H

#include <Arduino.h>

extern "C" {
#include "crisp/ir_nec.h"
}

namespace Crisp {

class NecReceiver {
public:
    explicit NecReceiver(uint8_t pin) : pin_(pin) {}
    ~NecReceiver() { end(); }
    NecReceiver(const NecReceiver &) = delete;
    NecReceiver &operator=(const NecReceiver &) = delete;

    // Use D2 or D3 on the Uno R3. One receiver can be active at a time.
    bool begin();
    void end();
    // Returns CRISP_IR_NEC_NONE, _FRAME, _REPEAT, or _INVALID.
    int read(crisp_ir_nec_frame &frame);

private:
    static NecReceiver *active_;
    static void changed();

    const uint8_t pin_;
    int interrupt_ = NOT_AN_INTERRUPT;
    crisp_ir_nec_capture capture_ = {};
};

}

#endif
