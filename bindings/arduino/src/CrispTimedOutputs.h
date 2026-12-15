// SPDX-License-Identifier: MIT
#ifndef CRISP_ARDUINO_TIMED_OUTPUTS_H
#define CRISP_ARDUINO_TIMED_OUTPUTS_H

#include <Arduino.h>

namespace Crisp {

class TimedOutput {
public:
    explicit TimedOutput(int pin, bool activeHigh = true)
        : pin_(pin), activeHigh_(activeHigh) {}
    TimedOutput(const TimedOutput &) = delete;
    TimedOutput &operator=(const TimedOutput &) = delete;
    ~TimedOutput() { cancel(); }

    bool begin() {
        if (pin_ < 0 || pin_ >= NUM_DIGITAL_PINS) return false;
        ready_ = true;
        cancel();
        pinMode(pin_, OUTPUT);
        return true;
    }

    bool set(bool enabled) {
        if (!ready_) return false;
        duration_ = 0;
        digitalWrite(pin_, enabled == activeHigh_ ? HIGH : LOW);
        return true;
    }

    bool pulse(unsigned long milliseconds) {
        if (!milliseconds || milliseconds > 0x7fffffffUL || !set(true)) return false;
        started_ = millis();
        duration_ = milliseconds;
        return true;
    }

    bool update() {
        if (duration_ && millis() - started_ >= duration_) cancel();
        return duration_ != 0;
    }

    void cancel() { set(false); }

private:
    const int pin_;
    const bool activeHigh_;
    bool ready_ = false;
    unsigned long started_ = 0, duration_ = 0;
};

using ActiveBuzzer = TimedOutput;
using Relay = TimedOutput;

class PassiveBuzzer {
public:
    explicit PassiveBuzzer(int pin) : pin_(pin) {}
    PassiveBuzzer(const PassiveBuzzer &) = delete;
    PassiveBuzzer &operator=(const PassiveBuzzer &) = delete;
    ~PassiveBuzzer() { cancel(); }

    bool begin() {
        if (pin_ < 0 || pin_ >= NUM_DIGITAL_PINS) return false;
        if (owner() && owner() != this && owner()->pin_ == pin_) return false;
        cancel();
        digitalWrite(pin_, LOW);
        pinMode(pin_, OUTPUT);
        ready_ = true;
        return true;
    }

    bool start(unsigned int frequency, unsigned long milliseconds) {
        if (!ready_ || frequency < 20 || frequency > 5000 ||
            milliseconds < 1 || milliseconds > 2000) return false;
        if (owner() && owner() != this && owner()->update()) return false;
        if (owner() == this) cancel();
        owner() = this;
        started_ = millis();
        duration_ = milliseconds;
        ::tone(pin_, frequency, milliseconds);
        return true;
    }

    bool update() {
        if (owner() == this && millis() - started_ >= duration_) cancel();
        return owner() == this;
    }

    void cancel() {
        if (owner() != this) return;
        ::noTone(pin_);
        digitalWrite(pin_, LOW);
        owner() = nullptr;
    }

private:
    static PassiveBuzzer *&owner() {
        static PassiveBuzzer *current = nullptr;
        return current;
    }

    const int pin_;
    bool ready_ = false;
    unsigned long started_ = 0, duration_ = 0;
};

} // namespace Crisp
#endif
