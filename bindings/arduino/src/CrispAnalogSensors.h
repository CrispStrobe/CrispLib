// SPDX-License-Identifier: MIT
#ifndef CRISP_ARDUINO_ANALOG_SENSORS_H
#define CRISP_ARDUINO_ANALOG_SENSORS_H

#include <Arduino.h>

extern "C" {
#include "crisp/analog_kit.h"
}

namespace Crisp {

struct AnalogPoint {
    int adc;
    int value;
};

class CalibratedAnalogInput {
public:
    bool calibrate(AnalogPoint low, AnalogPoint middle, AnalogPoint high) {
        return crisp_analog_curve_set(&curve_, low.adc, low.value, middle.adc,
                                      middle.value, high.adc, high.value) == 0;
    }

    int raw() const {
        if ((pin_ >= A0 && pin_ < A0 + NUM_ANALOG_INPUTS) ||
            (pin_ >= 0 && pin_ < NUM_ANALOG_INPUTS)) return analogRead(pin_);
        return CRISP_ANALOG_INVALID;
    }

protected:
    explicit CalibratedAnalogInput(int pin) : pin_(pin) {}
    int calibratedValue(int code) const { return crisp_analog_curve_read(&curve_, code); }

private:
    const int pin_;
    crisp_analog_curve curve_ = {};
};

class Photoresistor : public CalibratedAnalogInput {
public:
    explicit Photoresistor(int pin) : CalibratedAnalogInput(pin) {}
    int lux() const { return lux(raw()); }
    int lux(int code) const { return calibratedValue(code); }
};

class WaterLevel : public CalibratedAnalogInput {
public:
    explicit WaterLevel(int pin) : CalibratedAnalogInput(pin) {}
    int millimeters() const { return millimeters(raw()); }
    int millimeters(int code) const { return calibratedValue(code); }
};

} // namespace Crisp
#endif
