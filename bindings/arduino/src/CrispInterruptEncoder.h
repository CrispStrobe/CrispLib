// SPDX-License-Identifier: MIT
#ifndef CRISP_ARDUINO_INTERRUPT_ENCODER_H
#define CRISP_ARDUINO_INTERRUPT_ENCODER_H

#include "CrispLib.h"
#include <util/atomic.h>

namespace Crisp {

// Use two pins with external interrupts, such as D2 and D3 on the Uno R3.
class InterruptEncoder {
public:
    InterruptEncoder(uint8_t a, uint8_t b) : a_(a), b_(b), encoder_(a, b) {}
    InterruptEncoder(const InterruptEncoder &) = delete;
    InterruptEncoder &operator=(const InterruptEncoder &) = delete;
    ~InterruptEncoder() { end(); }

    bool begin(uint8_t edgesPerDetent = 4) {
        if (a_ == b_ || a_ >= NUM_DIGITAL_PINS || b_ >= NUM_DIGITAL_PINS ||
            digitalPinToInterrupt(a_) == NOT_AN_INTERRUPT ||
            digitalPinToInterrupt(b_) == NOT_AN_INTERRUPT ||
            (owner() && owner() != this)) return false;
        bool started = false;
        ATOMIC_BLOCK(ATOMIC_RESTORESTATE) {
            started = encoder_.begin(edgesPerDetent);
            if (started && owner() != this) {
                owner() = this;
                attachInterrupt(digitalPinToInterrupt(a_), edge, CHANGE);
                attachInterrupt(digitalPinToInterrupt(b_), edge, CHANGE);
            }
        }
        return started;
    }

    long position() const {
        long value;
        ATOMIC_BLOCK(ATOMIC_RESTORESTATE) { value = encoder_.position(); }
        return value;
    }

    void reset(long value = 0) {
        ATOMIC_BLOCK(ATOMIC_RESTORESTATE) {
            if (owner() == this) encoder_.update();
            encoder_.reset(value);
        }
    }

    void end() {
        ATOMIC_BLOCK(ATOMIC_RESTORESTATE) {
            if (owner() == this) {
                detachInterrupt(digitalPinToInterrupt(a_));
                detachInterrupt(digitalPinToInterrupt(b_));
                owner() = nullptr;
            }
        }
    }

private:
    static InterruptEncoder *volatile &owner() {
        static InterruptEncoder *volatile current = nullptr;
        return current;
    }

    static void edge() {
        if (auto encoder = owner()) encoder->encoder_.update();
    }

    const uint8_t a_, b_;
    RotaryEncoder encoder_;
};

} // namespace Crisp
#endif
