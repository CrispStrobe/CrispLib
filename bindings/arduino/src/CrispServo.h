// SPDX-License-Identifier: MIT
#ifndef CRISP_ARDUINO_SERVO_H
#define CRISP_ARDUINO_SERVO_H

#include <Arduino.h>
#include <Servo.h>
#include <util/atomic.h>

namespace Crisp {

// SG90 position control in an Arduino AVR sketch. The Arduino Servo
// backend generates servo pulses on Timer1 on the Uno R3.
class ServoSG90 {
public:
    ServoSG90() = default;
    ServoSG90(const ServoSG90 &) = delete;
    ServoSG90 &operator=(const ServoSG90 &) = delete;
    ~ServoSG90() { detach(); }

    bool attach(int pin) { return attach(pin, minimum_, maximum_); }

    bool attach(int pin, int minimumUs, int maximumUs) {
        if (pin < 0 || pin >= NUM_DIGITAL_PINS || pin > 63 || !validRange(minimumUs, maximumUs))
            return false;
        if (pin == pin_) return setEndpoints(minimumUs, maximumUs);
        detach();
        bool started = false;
        // Prime the midpoint before the timer interrupt can start a pulse.
        ATOMIC_BLOCK(ATOMIC_RESTORESTATE) {
            if (servo_.attach(pin) != INVALID_SERVO) {
                digitalWrite(pin, LOW);
                pin_ = pin;
                minimum_ = minimumUs;
                maximum_ = maximumUs;
                pulse_ = minimum_ + (maximum_ - minimum_) / 2;
                servo_.writeMicroseconds(pulse_);
                started = true;
            }
        }
        return started;
    }

    void detach() {
        if (!attached()) return;
        ATOMIC_BLOCK(ATOMIC_RESTORESTATE) {
            servo_.detach();
            // Servo AVR can leave the line high when detached mid-pulse.
            digitalWrite(pin_, LOW);
            pin_ = -1;
        }
    }

    bool attached() const { return pin_ >= 0; }
    int minimumUs() const { return minimum_; }
    int maximumUs() const { return maximum_; }

    bool setEndpoints(int minimumUs, int maximumUs) {
        if (!validRange(minimumUs, maximumUs)) return false;
        minimum_ = minimumUs;
        maximum_ = maximumUs;
        if (!attached()) return true;
        if (pulse_ < minimum_) return writeMicroseconds(minimum_);
        if (pulse_ > maximum_) return writeMicroseconds(maximum_);
        return true;
    }

    bool writeAngle(int degrees) {
        if (degrees < 0 || degrees > 180) return false;
        const long offset = (static_cast<long>(maximum_ - minimum_) * degrees + 90) / 180;
        return writeMicroseconds(minimum_ + static_cast<int>(offset));
    }

    bool writeMicroseconds(int microseconds) {
        if (!attached() || microseconds < minimum_ || microseconds > maximum_) return false;
        servo_.writeMicroseconds(microseconds);
        pulse_ = microseconds;
        return true;
    }

    // These are software commands. The SG90 has no position feedback.
    int readMicroseconds() const { return attached() ? pulse_ : -1; }

    int readAngle() const {
        if (!attached()) return -1;
        const int span = maximum_ - minimum_;
        return static_cast<int>((static_cast<long>(pulse_ - minimum_) * 180 + span / 2) / span);
    }

private:
    static bool validRange(int minimumUs, int maximumUs) {
        return minimumUs >= MIN_PULSE_WIDTH && maximumUs <= MAX_PULSE_WIDTH && minimumUs < maximumUs;
    }

    // Keep the backend's default limits; AVR Servo stores custom limits at
    // four-microsecond resolution in signed bytes. Check exact limits here.
    Servo servo_;
    int pin_ = -1, minimum_ = 1000, maximum_ = 2000, pulse_ = 1500;
};

} // namespace Crisp

#endif
