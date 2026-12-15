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

/* Whole-range preflight precedes any access. A zero-byte block allows a
 * null buffer and an address up to and including length. Read returns 0.
 * Update returns the number of bytes actually programmed. Negative results
 * are the byte API errors. If supplied, completed receives the successfully
 * processed prefix length, which includes unchanged bytes. On a write error
 * the first failing byte may have been programmed, but its tail is untouched. */
int crisp_uno_eeprom_read_block(int address, unsigned char *bytes, int count, int *completed);
int crisp_uno_eeprom_update_block(int address, const unsigned char *bytes, int count, int *completed);

/* The flat integer calls use a 32-byte staging buffer. Stage each byte with
 * blockput(index, value) or a blockread before updating. Blockget rejects
 * unstaged indices. A nonempty read replaces the staging buffer with its
 * completed prefix. A rejected request and a zero-byte request leave the
 * staging data unchanged. The progress counter is for the last block
 * read/update, including unchanged bytes on update. */
int clunoeepromblockcapacity(void);
int clunoeepromblockput(int index, int value);
int clunoeepromblockget(int index);
int clunoeepromblockread(int address, int count);
int clunoeepromblockupdate(int address, int count);
int clunoeepromblockprogress(void);

#endif
