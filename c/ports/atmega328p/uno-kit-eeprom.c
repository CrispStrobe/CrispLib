/* SPDX-License-Identifier: MIT */
#include <crisp/uno_kit_eeprom.h>
#include "uno-kit-timer1.h"

/* ATmega328P data-space addresses for both avr-gcc and ACK AVR. */
#define REG8(address) (*(volatile unsigned char *)(address))
#define EEPROM_CONTROL REG8(0x3f)
#define EEPROM_DATA REG8(0x40)
#define EEPROM_ADDRESS_LOW REG8(0x41)
#define EEPROM_ADDRESS_HIGH REG8(0x42)
#define FLASH_CONTROL REG8(0x57)
#define STATUS_REGISTER REG8(0x5f)
#define EEPROM_CAPACITY 1024
#define BUSY_TICKS 20000u
#define STALLED_TIMER_POLLS 32u

static int busy(void)
{
    return (EEPROM_CONTROL & 2) || (FLASH_CONTROL & 1);
}

static int wait_ready(void)
{
    unsigned short start = uno_kit_timer_ticks(), previous = start, now;
    unsigned int unchanged = STALLED_TIMER_POLLS;
    while (unchanged) {
        if (!busy()) return 0;
        now = uno_kit_timer_ticks();
        if ((unsigned short)(now - start) >= BUSY_TICKS) break;
        if (now == previous) --unchanged;
        else unchanged = STALLED_TIMER_POLLS;
        previous = now;
    }
    return CRISP_UNO_EEPROM_TIMEOUT;
}

static unsigned char enter_critical(void)
{
    unsigned char saved = STATUS_REGISTER;
    STATUS_REGISTER = saved & 0x7f;
    return saved;
}

static void select_address(int address)
{
    EEPROM_ADDRESS_HIGH = (unsigned char)((unsigned int)address >> 8);
    EEPROM_ADDRESS_LOW = (unsigned char)address;
}

static unsigned char read_selected(void)
{
    EEPROM_CONTROL |= 1;
    return EEPROM_DATA;
}

#if defined(__GNUC__) && defined(__AVR__)
static void crisp_uno_eeprom_strobe(void)
{
    /* The second instruction must follow within four cycles. The caller
     * holds interrupts off across address, data and both strobes. */
    __asm__ volatile("sbi 0x1f, 2\n\tsbi 0x1f, 1" ::: "memory");
}
#else
/* Native ACK uses the adjacent, cycle-exact assembler routine. */
extern void crisp_uno_eeprom_strobe(void);
#endif

int clunoeepromlength(void) { return EEPROM_CAPACITY; }

int clunoeepromread(int address)
{
    unsigned char saved;
    int result = CRISP_UNO_EEPROM_TIMEOUT;
    if (address < 0 || address >= EEPROM_CAPACITY) return CRISP_UNO_EEPROM_INVALID;
    if (wait_ready()) return CRISP_UNO_EEPROM_TIMEOUT;
    saved = enter_critical();
    if (!busy()) {
        select_address(address);
        result = read_selected();
    }
    STATUS_REGISTER = saved;
    return result;
}

int clunoeepromupdate(int address, int value)
{
    unsigned char saved;
    int result = CRISP_UNO_EEPROM_TIMEOUT;
    if (address < 0 || address >= EEPROM_CAPACITY || value < 0 || value > 255)
        return CRISP_UNO_EEPROM_INVALID;
    if (wait_ready()) return CRISP_UNO_EEPROM_TIMEOUT;
    saved = enter_critical();
    if (!busy()) {
        select_address(address);
        result = CRISP_UNO_EEPROM_UNCHANGED;
        if (read_selected() != value) {
            EEPROM_CONTROL &= 8; /* Atomic erase/write mode. Preserve EERIE. */
            EEPROM_DATA = (unsigned char)value;
            crisp_uno_eeprom_strobe();
            result = CRISP_UNO_EEPROM_CHANGED;
        }
    }
    STATUS_REGISTER = saved;
    if (result != CRISP_UNO_EEPROM_CHANGED) return result;

    result = clunoeepromread(address);
    if (result < 0) return result;
    return result == value ? CRISP_UNO_EEPROM_CHANGED : CRISP_UNO_EEPROM_VERIFY;
}
