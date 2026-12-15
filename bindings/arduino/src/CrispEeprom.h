// SPDX-License-Identifier: MIT
#ifndef CRISP_ARDUINO_EEPROM_H
#define CRISP_ARDUINO_EEPROM_H

#include <EEPROM.h>

namespace Crisp {

class UnoEeprom {
public:
    static int length() { return EEPROM.length(); }

    static int read(int address, uint8_t *bytes, int count, int *completed = nullptr) {
        if (completed) *completed = 0;
        if (!valid(address, bytes, count)) return -1;
        for (int i = 0; i < count; ++i) bytes[i] = EEPROM.read(address + i);
        if (completed) *completed = count;
        return 0;
    }

    static int update(int address, const uint8_t *bytes, int count, int *completed = nullptr) {
        if (completed) *completed = 0;
        if (!valid(address, bytes, count)) return -1;
        int changed = 0;
        for (int i = 0; i < count; ++i) {
            const int cell = address + i;
            const uint8_t value = bytes[i];
            if (EEPROM.read(cell) != value) {
                EEPROM.update(cell, value);
                if (EEPROM.read(cell) != value) return -2;
                ++changed;
            }
            if (completed) *completed = i + 1;
        }
        return changed;
    }

private:
    static bool valid(int address, const uint8_t *bytes, int count) {
        return address >= 0 && address <= length() && count >= 0 &&
               count <= length() - address && (bytes || count == 0);
    }
};

} // namespace Crisp
#endif
