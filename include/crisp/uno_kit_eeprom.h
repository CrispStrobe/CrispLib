/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_EEPROM_H
#define CRISP_UNO_KIT_EEPROM_H

/* Flat integer API for the ATmega328P's on-chip EEPROM. It owns the EEPROM
 * controller during foreground calls. Do not mix with EEPROM access from
 * an interrupt handler. No external pins are needed. A 10 ms Timer 1
 * wait and a fallback poll limit bound a stuck controller. */
enum crisp_uno_eeprom_status {
    CRISP_UNO_EEPROM_UNCHANGED = 0,
    CRISP_UNO_EEPROM_CHANGED = 1,
    CRISP_UNO_EEPROM_INVALID = -1,
    CRISP_UNO_EEPROM_TIMEOUT = -2,
    CRISP_UNO_EEPROM_VERIFY = -3
};

/* The length is 1024 bytes. Addresses are zero-based. */
int clunoeepromlength(void);
/* Return a byte in 0..255, or a negative status. */
int clunoeepromread(int address);
/* Accept a byte in 0..255. Skip programming when it already matches; wait
 * for completion and verify any changed byte before returning CHANGED. */
int clunoeepromupdate(int address, int value);

#endif
