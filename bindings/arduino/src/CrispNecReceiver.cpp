// SPDX-License-Identifier: MIT
#include "CrispNecReceiver.h"

namespace Crisp {

NecReceiver *NecReceiver::active_ = nullptr;

bool NecReceiver::begin() {
    if (active_ == this) return true;
    if (active_) return false;
    const int channel = digitalPinToInterrupt(pin_);
    if (channel == NOT_AN_INTERRUPT) return false;

    pinMode(pin_, INPUT);
    crisp_ir_nec_capture_begin(&capture_, digitalRead(pin_) == HIGH, micros());
    interrupt_ = channel;
    active_ = this;
    attachInterrupt(interrupt_, changed, CHANGE);
    return true;
}

void NecReceiver::end() {
    if (active_ != this) return;
    detachInterrupt(interrupt_);
    active_ = nullptr;
    interrupt_ = NOT_AN_INTERRUPT;
}

void NecReceiver::changed() {
    if (active_) {
        const unsigned long now = micros();
        crisp_ir_nec_capture_edge(&active_->capture_, digitalRead(active_->pin_) == HIGH, now);
    }
}

int NecReceiver::read(crisp_ir_nec_frame &frame) {
    return active_ == this ? crisp_ir_nec_capture_read(&capture_, &frame) : CRISP_IR_NEC_NONE;
}

}
