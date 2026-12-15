// SPDX-License-Identifier: MIT
#ifndef CRISP_ARDUINO_SOUND_H
#define CRISP_ARDUINO_SOUND_H

#include <Arduino.h>

extern "C" {
#include "crisp/sound.h"
}

namespace Crisp {

class Sound {
public:
    // On Uno, use A0..A5 for AO and a digital pin for DO. -1 omits a route.
    Sound(int analogPin, int digitalPin, bool activeHigh = true)
        : ao_(analogPin), do_(digitalPin), activeHigh_(activeHigh) {}

    bool begin(unsigned int samples = 32, unsigned int trigger = 64, unsigned int release = 16) {
        if ((ao_ != -1 && (ao_ < A0 || ao_ > A5)) || do_ < -1 || do_ >= NUM_DIGITAL_PINS || ao_ == do_)
            return false;
        if (ao_ >= 0 && (trigger > 1023 || crisp_sound_window_begin(&window_, samples, trigger, release)))
            return false;
        if (ao_ >= 0) pinMode(ao_, INPUT);
        if (do_ >= 0) pinMode(do_, INPUT);
        ready_ = true;
        return true;
    }

    int analog() const { return ready_ && ao_ >= 0 ? analogRead(ao_) : CRISP_SOUND_ERROR; }

    int sample() {
        const int value = analog();
        return value < 0 ? value : crisp_sound_window_push(&window_, static_cast<unsigned int>(value));
    }

    int peak() const {
        unsigned int value;
        return crisp_sound_window_peak(&window_, &value) ? CRISP_SOUND_ERROR : static_cast<int>(value);
    }

    bool active() const { return crisp_sound_window_active(&window_) == 1; }

    int comparator() const {
        if (!ready_ || do_ < 0) return CRISP_SOUND_ERROR;
        return crisp_sound_comparator(digitalRead(do_) == HIGH, activeHigh_);
    }

private:
    const int ao_, do_;
    const bool activeHigh_;
    bool ready_ = false;
    crisp_sound_window window_ = {};
};

}

#endif
