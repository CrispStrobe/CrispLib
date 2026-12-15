/* SPDX-License-Identifier: MIT */
#include <avr/io.h>
#include <crisp/hd44780_gpio.h>
#include <crisp/uno_kit.h>
#include <crisp/uno_kit_controls.h>

#if F_CPU != 16000000UL
#error The Uno kit controls require a 16 MHz CPU clock.
#endif

#define LCD_RS 16u
#define LCD_E 8u
#define LCD_DATA 60u
#define COILS 240u
#define ROWS 60u
#define COLS_D 192u
#define COLS_B 3u
#define ENCODER_AB 12u
#define ENCODER_SW 16u
#define ENCODER_PINS (ENCODER_AB | ENCODER_SW)

static unsigned char lcd_ready, lcd_entry;

static int timer_ready(void) { return !(TCCR1A & 3) && ((TCCR1B & 31) == 2); }

static void wait_ticks(unsigned int ticks)
{
    unsigned int start = TCNT1;
    while ((unsigned int)(TCNT1 - start) < ticks) {}
}

static void lcd_wait(void *context, unsigned int us)
{
    (void)context;
    while (us > 16000u) {
        wait_ticks(32000u);
        us -= 16000u;
    }
    wait_ticks(us * 2u);
}

static int lcd_nibble(void *context, int rs, unsigned char nibble)
{
    unsigned char bits = 0;
    (void)context;
    if (nibble & 1) bits |= 32;
    if (nibble & 2) bits |= 16;
    if (nibble & 4) bits |= 8;
    if (nibble & 8) bits |= 4;
    if (rs) PORTB |= LCD_RS;
    else PORTB &= 239u;
    PORTD = (PORTD & 195u) | bits;
    wait_ticks(2);
    PORTB |= LCD_E;
    wait_ticks(2);
    PORTB &= 247u;
    return 0;
}

static const struct crisp_lcd4 lcd = {0, lcd_nibble, lcd_wait};

int clparallellcdbegin(void)
{
    int result;
    if (!timer_ready()) return -1;
    PORTB &= 231u;
    DDRB |= LCD_RS | LCD_E;
    PORTD &= 195u;
    DDRD |= LCD_DATA;
    result = crisp_lcd4_begin(&lcd);
    lcd_ready = result == 0;
    lcd_entry = 2;  /* Increment, no display shift. */
    return result;
}

int clparallellcdcursor(int column, int row)
{
    return lcd_ready ? crisp_lcd4_cursor(&lcd, column, row) : -1;
}

int clparallellcdcommand(int byte)
{
    int result;
    if (!lcd_ready || byte < 0 || byte > 255) return -1;
    result = crisp_lcd4_command(&lcd, (unsigned char)byte);
    if (!result) {
        if (byte >= 4 && byte <= 7) lcd_entry = (unsigned char)(byte & 3);
        if (byte == 1) lcd_entry |= 2;  /* Clear forces increment, preserving shift. */
    }
    return result;
}

int clparallellcdclear(void) { return clparallellcdcommand(1); }
int clparallellcdhome(void) { return clparallellcdcommand(2); }

static int lcd_set_entry(int increment, int shift)
{
    int result;
    if (!lcd_ready) return -1;
    result = crisp_lcd4_entry_mode(&lcd, increment, shift);
    if (!result) lcd_entry = (unsigned char)((increment << 1) | shift);
    return result;
}

int clparallellcdlefttoright(void) { return lcd_set_entry(1, lcd_entry & 1); }
int clparallellcdrighttoleft(void) { return lcd_set_entry(0, lcd_entry & 1); }
int clparallellcdautoscroll(int enabled) { return lcd_set_entry((lcd_entry >> 1) & 1, enabled); }

int clparallellcdput(int byte)
{
    if (!lcd_ready || byte < 0 || byte > 255) return -1;
    return crisp_lcd4_put(&lcd, (unsigned char)byte);
}

int clparallellcdtext(const char *text, int length)
{
    int result = 0;
    if (!lcd_ready || !text || length < 0 || length > 80) return -1;
    while (length-- && !result) result = crisp_lcd4_put(&lcd, (unsigned char)*text++);
    return result;
}

static unsigned char stepper_ready, phase;
static int stepper_position, stepper_target;
static unsigned int stepper_previous;
static unsigned long stepper_interval, stepper_remaining;

static unsigned long ticks_per_step(unsigned int rate)
{
    unsigned long ticks = 2000u / rate;
    unsigned int remainder = 2000u % rate;
    int decimal;
    for (decimal = 0; decimal < 3; ++decimal) {
        remainder *= 10u;
        ticks *= 10u;
        ticks += remainder / rate;
        remainder %= rate;
    }
    return ticks;
}

int clstepperspeed(int rate)
{
    if (!stepper_ready || rate < 1 || rate > 1000) return -1;
    stepper_interval = ticks_per_step((unsigned int)rate);
    stepper_remaining = 0;
    stepper_previous = TCNT1;
    return 0;
}

int clstepperbegin(int rate)
{
    if (!timer_ready() || rate < 1 || rate > 1000) return -1;
    PORTD &= 15u;
    DDRD |= COILS;
    phase = 7;
    stepper_position = 0;
    stepper_target = 0;
    stepper_ready = 1;
    return clstepperspeed(rate);
}

int clsteppermoveto(int position)
{
    if (!stepper_ready) return -1;
    if (stepper_position == stepper_target) {
        stepper_previous = TCNT1;
        stepper_remaining = 0;
    }
    stepper_target = position;
    return 0;
}

int clstepperposition(void) { return stepper_position; }
int clsteppermoving(void) { return stepper_ready && stepper_position != stepper_target; }

static int stepper_due(void)
{
    unsigned int now = TCNT1;
    unsigned int delta = now - stepper_previous;
    stepper_previous = now;
    if (stepper_remaining <= delta) {
        stepper_remaining = stepper_interval;
        return 1;
    }
    stepper_remaining -= delta;
    return 0;
}

int clstepperrun(void)
{
    unsigned char mask;
    int direction;
    if (!stepper_ready) return -1;
    if (!clsteppermoving() || !stepper_due()) return 0;
    direction = stepper_target > stepper_position ? 1 : -1;
    phase = (unsigned char)((phase + direction + 8) & 7);
    mask = (unsigned char)crisp_stepper_coils(phase);
    PORTD = (PORTD & 15u) | (mask << 4);
    stepper_position += direction;
    return 1;
}

int clstepperstop(void)
{
    if (!stepper_ready) return -1;
    stepper_target = stepper_position;
    return 0;
}

int clstepperrelease(void)
{
    if (clstepperstop()) return -1;
    PORTD &= 15u;
    return 0;
}

struct debounce_timer {
    unsigned int previous;
    unsigned long remaining;
};

static void debounce_start(struct debounce_timer *clock, int ms)
{
    clock->previous = TCNT1;
    clock->remaining = 2000UL * (unsigned int)ms;
}

static int debounce_due(struct debounce_timer *clock)
{
    unsigned int now = TCNT1;
    unsigned int elapsed = now - clock->previous;
    clock->previous = now;
    if (clock->remaining <= elapsed) {
        clock->remaining = 0;
        return 1;
    }
    clock->remaining -= elapsed;
    return 0;
}

static unsigned char keypad_ready;
static int keypad_delay;
static unsigned int keypad_sample, keypad_down, keypad_pressed, keypad_released;
static struct debounce_timer keypad_clock;
static unsigned int keypad_hold_previous, keypad_held, keypad_hold_events;
static unsigned long keypad_hold_ticks, keypad_hold_now, keypad_hold_started[16];

int clkeypadbegin(int debounce_ms)
{
    if (!timer_ready() || debounce_ms < 0 || debounce_ms > 1000) return -1;
    DDRD &= 3u;
    DDRB &= 252u;
    PORTD = (PORTD & 3u) | COLS_D;
    PORTB |= COLS_B;
    keypad_delay = debounce_ms;
    keypad_sample = keypad_down = keypad_pressed = keypad_released = 0;
    keypad_hold_ticks = 0;
    keypad_held = keypad_hold_events = 0;
    debounce_start(&keypad_clock, debounce_ms);
    keypad_ready = 1;
    return 0;
}

static unsigned char keypad_row(int row)
{
    unsigned char pin = (unsigned char)(4u << row);
    unsigned char d, b;
    DDRD |= pin;
    wait_ticks(8);
    d = (PIND >> 6) & 3u;
    b = PINB & 3u;
    DDRD &= (unsigned char)(255u ^ pin);
    return (unsigned char)((d | (b << 2)) ^ 15u);
}

static int keypad_read(unsigned int *sample)
{
    unsigned char rows[4];
    int row, prior;
    *sample = 0;
    for (row = 0; row < 4; ++row) {
        rows[row] = keypad_row(row);
        for (prior = 0; prior < row; ++prior) {
            unsigned char common = rows[row] & rows[prior];
            if (common & (common - 1)) return -1;
        }
        *sample |= (unsigned int)rows[row] << (row * 4);
    }
    return 0;
}

static void keypad_track_holds(unsigned int restart)
{
    unsigned int pending = keypad_down & ~keypad_held;
    int index;
    for (index = 0; pending; ++index, pending >>= 1, restart >>= 1) {
        if (!(pending & 1u)) continue;
        if (restart & 1u) keypad_hold_started[index] = keypad_hold_now;
        else if (keypad_hold_now - keypad_hold_started[index] >= keypad_hold_ticks)
            keypad_hold_events |= 1u << index;
    }
    keypad_held |= keypad_hold_events;
}

int clkeypadhold(int hold_ms)
{
    if (!keypad_ready || hold_ms < 0) return -1;
    keypad_hold_ticks = 2000UL * (unsigned int)hold_ms;
    keypad_hold_now = 0;
    keypad_hold_previous = TCNT1;
    keypad_hold_events = 0;
    if (keypad_hold_ticks) keypad_track_holds(keypad_down);
    return 0;
}

int clkeypadscan(void)
{
    unsigned int sample, now;
    int ambiguous;
    if (!keypad_ready) return -1;
    keypad_pressed = keypad_released = keypad_hold_events = 0;
    ambiguous = keypad_read(&sample);
    if (keypad_hold_ticks) {
        now = TCNT1;
        keypad_hold_now += (unsigned int)(now - keypad_hold_previous);
        keypad_hold_previous = now;
    }
    if (ambiguous) {
        keypad_sample = keypad_down;
        debounce_start(&keypad_clock, keypad_delay);
        if (keypad_hold_ticks) keypad_track_holds(keypad_down);
        return 0;
    }
    if (sample != keypad_sample) {
        keypad_sample = sample;
        debounce_start(&keypad_clock, keypad_delay);
    }
    if (!debounce_due(&keypad_clock)) return 0;
    if (sample != keypad_down) {
        keypad_pressed = sample & ~keypad_down;
        keypad_released = keypad_down & ~sample;
        keypad_down = sample;
        keypad_held &= sample;
    }
    if (keypad_hold_ticks) keypad_track_holds(keypad_pressed);
    return !!(keypad_pressed | keypad_released | keypad_hold_events);
}

int clkeypadstate(int index)
{
    unsigned int bit;
    if (!keypad_ready || index < 0 || index > 15) return -1;
    bit = 1u << index;
    if (keypad_pressed & bit) return 2;
    if (keypad_released & bit) return 3;
    if (keypad_hold_events & bit) return 4;
    return !!(keypad_down & bit);
}

int clkeypadchar(int index)
{
    static const char keys[] = "123A456B789C*0#D";
    return index >= 0 && index < 16 ? keys[index] : -1;
}

static unsigned char encoder_ready, last_edge, button_down, button_sample;
static int encoder_edges, encoder_partial, encoder_position;
static struct debounce_timer button_clock;

static unsigned char encoder_level(void) { return (PINB & ENCODER_AB) >> 2; }
static unsigned char button_level(void) { return !(PINB & ENCODER_SW); }

int clencoderbegin(int edges)
{
    if (!timer_ready() || (edges != 1 && edges != 2 && edges != 4)) return -1;
    DDRB &= 227u;
    PORTB |= ENCODER_PINS;
    encoder_edges = edges;
    encoder_partial = encoder_position = 0;
    last_edge = encoder_level();
    button_down = button_sample = button_level();
    debounce_start(&button_clock, 20);
    encoder_ready = 1;
    return 0;
}

int clencoderpoll(void)
{
    unsigned char levels, pressed;
    int edge;
    if (!encoder_ready) return -2;
    pressed = button_level();
    if (pressed != button_sample) {
        button_sample = pressed;
        debounce_start(&button_clock, 20);
    }
    if (debounce_due(&button_clock)) button_down = pressed;
    levels = encoder_level();
    if (levels == last_edge) return 0;
    edge = crisp_quadrature_edge(last_edge, levels);
    last_edge = levels;
    if (!edge) {
        encoder_partial = 0;
        return 0;
    }
    encoder_partial += edge;
    if (encoder_partial != encoder_edges && encoder_partial != -encoder_edges) return 0;
    encoder_partial = 0;
    if ((edge > 0 && encoder_position == 32767) || (edge < 0 && encoder_position == -32767 - 1)) return 0;
    encoder_position += edge;
    return edge;
}

int clencoderposition(void) { return encoder_position; }

int clencoderreset(int position)
{
    if (!encoder_ready) return -1;
    encoder_position = position;
    encoder_partial = 0;
    last_edge = encoder_level();
    return 0;
}

int clencoderbutton(void) { return encoder_ready ? button_down : -1; }
