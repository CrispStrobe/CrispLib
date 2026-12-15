/* SPDX-License-Identifier: MIT */
#include <avr/io.h>
#include <crisp/uno_kit.h>
#include <crisp/uno_kit_sensing.h>

#if F_CPU != 16000000UL
#error The Uno sensing provider requires a 16 MHz CPU clock.
#endif

/* The native kit startup selects Timer 1 normal mode at F_CPU / 8. */
#define DHT_START_TICKS 40000u
#define DHT_RESPONSE_TICKS 240u
#define DHT_BIT_TICKS 220u
#define SONAR_TRIGGER_TICKS 24u
#define SONAR_TIMEOUT_TICKS 56000u

struct sensing_pin {
    volatile const unsigned char *input;
    volatile unsigned char *direction;
    volatile unsigned char *output;
    unsigned char mask;
};

static struct sensing_pin dht, trigger, echo;
static int dht_pin = -1, trigger_pin = -1, echo_pin = -1;
static int temperature, humidity;
static unsigned char dht_ready;

static int timer_ready(void)
{
    return (TCCR1A & 3) == 0 && (TCCR1B & 31) == 2;
}

static int valid_pin(int number)
{
    return number >= 2 && number <= 13;
}

static void configure_pin(struct sensing_pin *pin, int number)
{
    if (number < 8) {
        pin->input = &PIND;
        pin->direction = &DDRD;
        pin->output = &PORTD;
    } else {
        pin->input = &PINB;
        pin->direction = &DDRB;
        pin->output = &PORTB;
        number -= 8;
    }
    pin->mask = (unsigned char)(1u << number);
}

static void input_pin(const struct sensing_pin *pin)
{
    *pin->direction &= (unsigned char)~pin->mask;
    *pin->output &= (unsigned char)~pin->mask;
}

static int wait_ticks(unsigned int ticks)
{
    unsigned int start = TCNT1;
    unsigned int polls = 60000u;
    while ((unsigned int)(TCNT1 - start) < ticks) {
        if (--polls == 0) return CRISP_SENSING_TIMEOUT;
    }
    return 0;
}

static int edge(const struct sensing_pin *pin, int high, unsigned int span, unsigned int *at)
{
    volatile const unsigned char *input = pin->input;
    unsigned char mask = pin->mask;
    unsigned char target = high ? mask : 0;
    unsigned int start = TCNT1;
    unsigned int polls = 60000u;
    while ((*input & mask) != target) {
        if ((unsigned int)(TCNT1 - start) >= span || --polls == 0)
            return CRISP_SENSING_TIMEOUT;
    }
    *at = TCNT1;
    return 0;
}

int cldht11begin(int pin)
{
    if (!timer_ready() || !valid_pin(pin) || pin == trigger_pin || pin == echo_pin)
        return CRISP_SENSING_CONFIG;
    configure_pin(&dht, pin);
    input_pin(&dht);
    dht_pin = pin;
    dht_ready = 0;
    return 0;
}

static int dht_response(unsigned int *at)
{
    unsigned int start, high;
    if (edge(&dht, 0, DHT_RESPONSE_TICKS, &start) ||
        edge(&dht, 1, DHT_RESPONSE_TICKS, &high) ||
        edge(&dht, 0, DHT_RESPONSE_TICKS, at)) return CRISP_SENSING_TIMEOUT;
    if ((unsigned int)(high - start) < 80u || (unsigned int)(*at - high) < 80u)
        return CRISP_SENSING_RANGE;
    return 0;
}

static int dht_bit(unsigned int *at)
{
    unsigned int high, low_ticks, high_ticks;
    if (edge(&dht, 1, DHT_BIT_TICKS, &high)) return CRISP_SENSING_TIMEOUT;
    low_ticks = high - *at;
    if (edge(&dht, 0, DHT_BIT_TICKS, at)) return CRISP_SENSING_TIMEOUT;
    high_ticks = *at - high;
    if (low_ticks < 48u || low_ticks > 170u || high_ticks < 24u || high_ticks > 200u)
        return CRISP_SENSING_RANGE;
    return high_ticks >= 100u;
}

int cldht11read(void)
{
    unsigned char frame[5];
    unsigned int at;
    int i, j, bit, status;
    dht_ready = 0;
    if (dht_pin < 0 || !timer_ready()) return CRISP_SENSING_CONFIG;
    if (!(*dht.input & dht.mask)) return CRISP_SENSING_TIMEOUT;
    *dht.output &= (unsigned char)~dht.mask;
    *dht.direction |= dht.mask;
    status = wait_ticks(DHT_START_TICKS);
    input_pin(&dht);
    if (status) return status;
    status = dht_response(&at);
    if (status) return status;
    for (i = 0; i < 5; ++i) {
        frame[i] = 0;
        for (j = 0; j < 8; ++j) {
            bit = dht_bit(&at);
            if (bit < 0) return bit;
            frame[i] = (unsigned char)((frame[i] << 1) | bit);
        }
    }
    status = crisp_dht11_decode(frame, &temperature, &humidity);
    if (status) return status == -2 ? CRISP_SENSING_CHECKSUM : CRISP_SENSING_RANGE;
    dht_ready = 1;
    return 0;
}

int cldht11temperature(void)
{
    return dht_ready ? temperature : CRISP_SENSING_NO_TEMPERATURE;
}

int cldht11humidity(void)
{
    return dht_ready ? humidity : CRISP_SENSING_CONFIG;
}

int clhcsr04begin(int trig, int receive)
{
    if (!timer_ready() || !valid_pin(trig) || !valid_pin(receive) ||
        trig == receive || trig == dht_pin || receive == dht_pin) return CRISP_SENSING_CONFIG;
    if (trigger_pin >= 0) input_pin(&trigger);
    configure_pin(&trigger, trig);
    configure_pin(&echo, receive);
    *trigger.output &= (unsigned char)~trigger.mask;
    *trigger.direction |= trigger.mask;
    input_pin(&echo);
    trigger_pin = trig;
    echo_pin = receive;
    return 0;
}

int clhcsr04millimeters(void)
{
    unsigned int rise, fall, width;
    int status, mm;
    if (trigger_pin < 0 || !timer_ready()) return CRISP_SENSING_CONFIG;
    if (*echo.input & echo.mask) return CRISP_SENSING_TIMEOUT;
    *trigger.output |= trigger.mask;
    status = wait_ticks(SONAR_TRIGGER_TICKS);
    *trigger.output &= (unsigned char)~trigger.mask;
    if (status || edge(&echo, 1, SONAR_TIMEOUT_TICKS, &rise) ||
        edge(&echo, 0, SONAR_TIMEOUT_TICKS, &fall)) return CRISP_SENSING_TIMEOUT;
    width = fall - rise;
    mm = crisp_hcsr04_mm(width / 2u);
    return mm < 0 ? CRISP_SENSING_RANGE : mm;
}
