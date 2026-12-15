// SPDX-License-Identifier: MIT
#ifndef CRISP_ARDUINO_PIR_H
#define CRISP_ARDUINO_PIR_H

#include <Arduino.h>

extern "C" {
#include "crisp/pir.h"
}

namespace Crisp {

class Pir {
public:
    explicit Pir(uint8_t pin) : pin_(pin) {}

    bool begin(unsigned long warmupMs = CRISP_PIR_HCSR501_WARMUP_MS) {
        if (pin_ >= NUM_DIGITAL_PINS) return false;
        pinMode(pin_, INPUT);
        return crisp_pir_begin(&state_, millis(), warmupMs) == CRISP_PIR_NONE;
    }

    int update() {
        if (!state_.initialized) return CRISP_PIR_ERROR;
        return crisp_pir_update(&state_, digitalRead(pin_) == HIGH, millis());
    }

    bool ready() const { return crisp_pir_ready(&state_) != 0; }
    int level() const { return crisp_pir_level(&state_); }
    bool motion() const { return level() == HIGH; }

private:
    const uint8_t pin_;
    crisp_pir state_ = {};
};

}

#endif
