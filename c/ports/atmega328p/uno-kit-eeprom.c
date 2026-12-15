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

static int valid_block(int address, int count)
{
    return address >= 0 && address <= EEPROM_CAPACITY && count >= 0 &&
        count <= EEPROM_CAPACITY - address;
}

int crisp_uno_eeprom_read_block(int address, unsigned char *bytes, int count, int *completed)
{
    int i, result = CRISP_UNO_EEPROM_UNCHANGED;
    if (completed) *completed = 0;
    if (!valid_block(address, count) || (count && !bytes)) return CRISP_UNO_EEPROM_INVALID;
    for (i = 0; i < count; ++i) {
        result = clunoeepromread(address + i);
        if (result < 0) break;
        bytes[i] = (unsigned char)result;
    }
    if (completed) *completed = i;
    return i == count ? CRISP_UNO_EEPROM_UNCHANGED : result;
}

int crisp_uno_eeprom_update_block(int address, const unsigned char *bytes, int count, int *completed)
{
    int i, result = CRISP_UNO_EEPROM_UNCHANGED, changed = 0;
    if (completed) *completed = 0;
    if (!valid_block(address, count) || (count && !bytes)) return CRISP_UNO_EEPROM_INVALID;
    for (i = 0; i < count; ++i) {
        result = clunoeepromupdate(address + i, bytes[i]);
        if (result < 0) break;
        changed += result;
    }
    if (completed) *completed = i;
    return i == count ? changed : result;
}

#define BLOCK_CAPACITY 32
static unsigned char block[BLOCK_CAPACITY];
static unsigned char staged[BLOCK_CAPACITY / 8];
static int block_progress;

static int valid_index(int index)
{
    return index >= 0 && index < BLOCK_CAPACITY;
}

static int has_byte(int index)
{
    return (staged[index / 8] & (1u << (index % 8))) != 0;
}

static void mark_byte(int index)
{
    staged[index / 8] |= (unsigned char)(1u << (index % 8));
}

int clunoeepromblockcapacity(void) { return BLOCK_CAPACITY; }
int clunoeepromblockprogress(void) { return block_progress; }

int clunoeepromblockput(int index, int value)
{
    if (!valid_index(index) || value < 0 || value > 255) return CRISP_UNO_EEPROM_INVALID;
    block[index] = (unsigned char)value;
    mark_byte(index);
    return CRISP_UNO_EEPROM_UNCHANGED;
}

int clunoeepromblockget(int index)
{
    if (!valid_index(index) || !has_byte(index)) return CRISP_UNO_EEPROM_INVALID;
    return block[index];
}

int clunoeepromblockread(int address, int count)
{
    int i, result;
    block_progress = 0;
    if (count > BLOCK_CAPACITY || !valid_block(address, count)) return CRISP_UNO_EEPROM_INVALID;
    if (!count) return CRISP_UNO_EEPROM_UNCHANGED;
    for (i = 0; i < (int)sizeof staged; ++i) staged[i] = 0;
    result = crisp_uno_eeprom_read_block(address, block, count, &block_progress);
    for (i = 0; i < block_progress; ++i) mark_byte(i);
    return result;
}

int clunoeepromblockupdate(int address, int count)
{
    int i;
    block_progress = 0;
    if (count > BLOCK_CAPACITY || !valid_block(address, count)) return CRISP_UNO_EEPROM_INVALID;
    for (i = 0; i < count; ++i)
        if (!has_byte(i)) return CRISP_UNO_EEPROM_INVALID;
    return crisp_uno_eeprom_update_block(address, block, count, &block_progress);
}
