/* SPDX-License-Identifier: MIT */
#include <crisp/uno_kit_language.h>
#ifdef CRISP_UNO_KIT_TIMER_CONSOLE
#include <avr/io.h>
#include "uno-kit-timer1.h"
#else
#include "i2c-pins.h"
#endif

#ifndef CRISP_UNO_KIT_CONSOLE_ONLY
#include <crisp/ds1307.h>
#include <crisp/qmi8658c.h>
#include <crisp/seven_segment.h>

#define DATA _BV(0)
#define LATCH _BV(1)
#define CLOCK _BV(2)
#define DIGITS (_BV(2) | _BV(3) | _BV(4) | _BV(5))
#define SLOT_TICKS 5000u

static struct crisp_qmi8658c imu;
static struct crisp_qmi8658c_raw motion;
static unsigned char clock_fields[CRISP_RTC_FIELDS];
static unsigned char clock_ready, motion_ready, shift_ready;
static unsigned char display[4], digit, display_ready, common_anode, digit_active_high, duty;
static unsigned int slot_start;
#endif

#ifndef CRISP_UNO_KIT_TIMER_CONSOLE
static struct crisp_i2c_bus i2c;
#endif

int crisp_atmega328p_circuit_init(void)
{
#ifdef CRISP_UNO_KIT_TIMER_CONSOLE
    TCCR1A = 0;
    TCCR1B = 0;
    TCNT1 = 0;
    TCCR1B = _BV(CS11);
    return 0;
#else
    static struct crisp_i2c_byte_bus bytes;
    return bind_i2c(&i2c, &bytes);
#endif
}

/* UART0 is set up by the selected C or ACK program startup. */
int clkitput(int value)
{
    volatile unsigned char *status = (volatile unsigned char *)0xc0;
    volatile unsigned char *data = (volatile unsigned char *)0xc6;
    if (value < 0 || value > 255) return -1;
    while (!(*status & 32)) {}
    *data = (unsigned char)value;
    return 0;
}

int clkitprint(int value)
{
    unsigned int magnitude = (unsigned int)value;
    unsigned char bytes[5];
    int count = 0;
    if (value < 0) {
        (void)clkitput('-');
        magnitude = 0u - magnitude;
    }
    do {
        bytes[count++] = (unsigned char)('0' + magnitude % 10u);
        magnitude /= 10u;
    } while (magnitude);
    while (count) (void)clkitput(bytes[--count]);
    return 0;
}

int clkitwait(int ms)
{
#ifdef CRISP_UNO_KIT_TIMER_CONSOLE
    if (ms < 0 || ms > 32767) return -1;
    while (ms > 0) {
        const unsigned int slice = ms > 60 ? 60 : (unsigned int)ms;
        uno_kit_timer_wait_us(0, slice * 1000u);
        ms -= (int)slice;
    }
    return 0;
#else
    return ms < 0 ? -1 : i2c.delay_ms(i2c.context, ms);
#endif
}

#ifndef CRISP_UNO_KIT_CONSOLE_ONLY
static int begin_imu(int address, const struct crisp_qmi8658c_config *config)
{
    motion_ready = 0;
    if (address) return crisp_qmi8658c_begin(&imu, &i2c, address, config);
    if (!crisp_qmi8658c_begin(&imu, &i2c, CRISP_QMI8658C_ADDRESS_HIGH, config)) return 0;
    return crisp_qmi8658c_begin(&imu, &i2c, CRISP_QMI8658C_ADDRESS_LOW, config);
}

int clqmi8658cconfigure(int address, int accel_g, int gyro_dps, int rate, int accel_filter, int gyro_filter)
{
    struct crisp_qmi8658c_config config;
    if (rate < 0 || rate > 8 || accel_filter < 0 || accel_filter > 4 || gyro_filter < 0 || gyro_filter > 4) return -1;
    config.accel_g = accel_g;
    config.gyro_dps = gyro_dps;
    config.rate = (enum crisp_qmi8658c_rate)rate;
    config.accel_filter = (enum crisp_qmi8658c_filter)accel_filter;
    config.gyro_filter = (enum crisp_qmi8658c_filter)gyro_filter;
    return begin_imu(address, &config);
}

int clqmi8658cbegin(int address) { return begin_imu(address, 0); }

int clqmi8658csample(void)
{
    int result = crisp_qmi8658c_read_raw(&imu, &motion);
    if (result) motion_ready = result == 1;
    return result;
}

int clqmi8658cbyte(int field, int high)
{
    unsigned int raw;
    if (!motion_ready || field < 0 || field > 6 || (high != 0 && high != 1)) return -1;
    if (field == 6) raw = (unsigned int)motion.temperature;
    else if (field >= 3) raw = (unsigned int)motion.gyro[field - 3];
    else raw = (unsigned int)motion.accel[field];
    return (raw >> (high * 8)) & 255;
}

int clqmi8658cend(void)
{
    motion_ready = 0;
    return crisp_qmi8658c_end(&imu);
}

int clds1307read(void)
{
    int result = crisp_ds1307_read(&i2c, clock_fields);
    clock_ready = result == 0;
    return result;
}

int clds1307field(int field)
{
    return clock_ready && field >= 0 && field < CRISP_RTC_FIELDS ? clock_fields[field] : -1;
}

int clds1307set(int year, int month, int day, int hour, int minute, int second)
{
    static const unsigned short days_before[] = {0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334};
    unsigned char fields[CRISP_RTC_FIELDS];
    unsigned int offset, days;
    if (year < 2000 || year > 2099 || month < 1 || month > 12 || day < 1 || day > 31 ||
        hour < 0 || hour > 23 || minute < 0 || minute > 59 || second < 0 || second > 59) return -1;
    offset = (unsigned int)(year - 2000);
    days = 365u * offset + (offset + 3u) / 4u + days_before[month - 1] + day - 1;
    if (month > 2 && offset % 4u == 0) ++days;
    fields[0] = (unsigned char)second;
    fields[1] = (unsigned char)minute;
    fields[2] = (unsigned char)hour;
    fields[3] = (unsigned char)((days + 6u) % 7u + 1u); /* 2000-01-01 was Saturday. */
    fields[4] = (unsigned char)day;
    fields[5] = (unsigned char)month;
    fields[6] = (unsigned char)offset;
    clock_ready = 0;
    return crisp_ds1307_set(&i2c, fields);
}

int clds1307running(void) { return crisp_ds1307_running(&i2c); }

int clds1307ramread(int offset)
{
    unsigned char byte;
    int result = crisp_ds1307_ram_read(&i2c, offset, &byte, 1);
    return result ? result : byte;
}

int clds1307ramwrite(int offset, int value)
{
    unsigned char byte = (unsigned char)value;
    if (value < 0 || value > 255) return -1;
    return crisp_ds1307_ram_write(&i2c, offset, &byte, 1);
}

int clds1307squarewave(int mode) { return crisp_ds1307_square_wave(&i2c, (enum crisp_ds1307_output)mode); }

static void shift(unsigned char byte)
{
    int bit;
    PORTB &= (unsigned char)~LATCH;
    for (bit = 0; bit < 8; ++bit) {
        if (byte & 128) PORTB |= DATA;
        else PORTB &= (unsigned char)~DATA;
        PORTB |= CLOCK;
        PORTB &= (unsigned char)~CLOCK;
        byte <<= 1;
    }
    PORTB |= LATCH;
}

static void shift_begin(void)
{
    PORTB &= (unsigned char)~(DATA | LATCH | CLOCK);
    DDRB |= DATA | LATCH | CLOCK;
    shift(0);
    shift_ready = 1;
}

int clshift595begin(void)
{
    if (display_ready) return -1;
    shift_begin();
    return 0;
}

int clshift595write(int byte)
{
    if (byte < 0 || byte > 255 || !shift_ready || display_ready) return -1;
    shift((unsigned char)byte);
    return 0;
}

static void blank(void)
{
    if (digit_active_high) PORTD &= (unsigned char)~DIGITS;
    else PORTD |= DIGITS;
}

int clsevensegmentbegin(int anode, int active_high)
{
    if ((anode != 0 && anode != 1) || (active_high != 0 && active_high != 1)) return -1;
    common_anode = (unsigned char)anode;
    digit_active_high = (unsigned char)active_high;
    blank();
    DDRD |= DIGITS;
    shift_begin();
    display_ready = 1;
    duty = 100;
    digit = 3;
    slot_start = TCNT1 - SLOT_TICKS;
    return clsevensegmentclear();
}

int clsevensegmentnumber(int value, int decimals, int leading_zeroes)
{
    return display_ready ? crisp_seven_segment_number(display, 4, value, decimals, leading_zeroes) : -1;
}

int clsevensegmentpattern(int index, int pattern)
{
    if (!display_ready || index < 0 || index > 3 || pattern < 0 || pattern > 255) return -1;
    display[index] = (unsigned char)pattern;
    return 0;
}

int clsevensegmentbrightness(int percent)
{
    if (!display_ready || percent < 0 || percent > 100) return -1;
    duty = (unsigned char)percent;
    if (!duty) blank();
    return 0;
}

int clsevensegmentrefresh(void)
{
    unsigned int elapsed;
    unsigned char mask, pattern;
    if (!display_ready) return -1;
    elapsed = TCNT1 - slot_start;
    if (elapsed < SLOT_TICKS) {
        if (elapsed >= 50u * duty) blank();
        return 0;
    }
    slot_start = TCNT1;
    blank();
    digit = (digit + 1) & 3;
    pattern = display[digit];
    shift((unsigned char)(common_anode ? ~pattern : pattern));
    if (!duty || !pattern) return 0;
    mask = (unsigned char)_BV(digit + 2);
    if (digit_active_high) PORTD |= mask;
    else PORTD &= (unsigned char)~mask;
    return 0;
}

int clsevensegmentclear(void)
{
    int i;
    if (!display_ready) return -1;
    blank();
    for (i = 0; i < 4; ++i) display[i] = 0;
    shift(common_anode ? 255 : 0);
    return 0;
}
#endif
