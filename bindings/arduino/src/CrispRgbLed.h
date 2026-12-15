// SPDX-License-Identifier: MIT
#ifndef CRISP_ARDUINO_RGB_LED_H
#define CRISP_ARDUINO_RGB_LED_H

#include <Arduino.h>

extern "C" {
#include "crisp/rgb_led.h"
}

namespace Crisp {

class RgbLed {
public:
    enum Polarity { CommonCathode, CommonAnode };

    bool begin(uint8_t red = 6, uint8_t green = 5, uint8_t blue = 3,
               Polarity polarity = CommonCathode) {
        if (red >= NUM_DIGITAL_PINS || green >= NUM_DIGITAL_PINS || blue >= NUM_DIGITAL_PINS ||
            red == green || red == blue || green == blue || !digitalPinHasPWM(red) ||
            !digitalPinHasPWM(green) || !digitalPinHasPWM(blue) ||
            (polarity != CommonCathode && polarity != CommonAnode)) {
            return false;
        }
        end();
        pins_[0] = red;
        pins_[1] = green;
        pins_[2] = blue;
        polarity_ = polarity;
        brightness_ = 255;
        for (uint8_t channel = 0; channel < 3; ++channel) {
            color_[channel] = 0;
            digitalWrite(pins_[channel], polarity_ == CommonAnode ? HIGH : LOW);
            pinMode(pins_[channel], OUTPUT);
        }
        started_ = true;
        return true;
    }

    bool write(int red, int green, int blue) {
        if (!started_ || !validLevel(red) || !validLevel(green) || !validLevel(blue)) {
            return false;
        }
        color_[0] = red;
        color_[1] = green;
        color_[2] = blue;
        update();
        return true;
    }

    bool setBrightness(int level) {
        if (!started_ || !validLevel(level)) return false;
        brightness_ = level;
        update();
        return true;
    }

    bool clear() { return write(0, 0, 0); }

    void end() {
        if (!started_) return;
        clear();
        for (uint8_t channel = 0; channel < 3; ++channel) {
            pinMode(pins_[channel], INPUT);
            digitalWrite(pins_[channel], LOW);
        }
        started_ = false;
    }

private:
    static bool validLevel(int level) { return level >= 0 && level <= 255; }

    void update() const {
        for (uint8_t channel = 0; channel < 3; ++channel) {
            analogWrite(pins_[channel],
                        crisp_rgb_duty(color_[channel], brightness_, polarity_ == CommonAnode));
        }
    }

    uint8_t pins_[3], color_[3], brightness_;
    Polarity polarity_;
    bool started_ = false;
};

} // namespace Crisp
#endif
