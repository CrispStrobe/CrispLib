/* SPDX-License-Identifier: MIT */
/* Optional native Uno replay. Link against simavr and run with the
 * uno-kit-sensing HEX built from either the CrispBASIC or Pascal example. */
#include <assert.h>
#include <stdio.h>
#include <string.h>

#include <avr_ioport.h>
#include <avr_uart.h>
#include <sim_avr.h>
#include <sim_cycle_timers.h>
#include <sim_hex.h>
#include <sim_io.h>
#include <sim_irq.h>

#define DHT_DATA (1u << 7)
#define CYCLES_PER_US 16u

struct fixture {
    avr_t *avr;
    avr_irq_t *data, *echo;
    unsigned int output, trigger, requests, pings, pulse;
    avr_cycle_count_t trigger_start;
    unsigned int durations[83];
    unsigned int lines, length;
    char console[512];
};

static avr_cycle_count_t dht_frame(avr_t *avr, avr_cycle_count_t when, void *context)
{
    struct fixture *f = context;
    unsigned int pulse = f->pulse++;
    (void)avr;
    avr_raise_irq(f->data, pulse & 1u);
    if (pulse == 83u) return 0;
    return when + f->durations[pulse] * CYCLES_PER_US;
}

static void direction(struct avr_irq_t *irq, uint32_t mask, void *context)
{
    struct fixture *f = context;
    unsigned int output = (mask & DHT_DATA) != 0;
    unsigned char frame[] = {55, 0, 24, 0, 79};
    unsigned int i;
    (void)irq;
    if (f->output && !output) {
        f->requests++;
        if (f->requests != 2u) {
            if (f->requests == 3u) frame[4] ^= 1u;
            f->durations[0] = f->durations[1] = 80;
            for (i = 0; i < 40u; ++i) {
                f->durations[2 + 2 * i] = 50;
                f->durations[3 + 2 * i] = frame[i / 8] & (128u >> (i % 8)) ? 70 : 27;
            }
            f->durations[82] = 50;
            f->pulse = 0;
            avr_cycle_timer_register_usec(f->avr, 32, dht_frame, f);
        }
    }
    f->output = output;
}

static avr_cycle_count_t end_echo(avr_t *avr, avr_cycle_count_t when, void *context)
{
    const struct fixture *f = context;
    (void)avr;
    (void)when;
    avr_raise_irq(f->echo, 0);
    return 0;
}

static avr_cycle_count_t start_echo(avr_t *avr, avr_cycle_count_t when, void *context)
{
    const struct fixture *f = context;
    unsigned int width = f->pings == 1u ? 1000u : 60u;
    (void)when;
    avr_raise_irq(f->echo, 1);
    avr_cycle_timer_register_usec(avr, width, end_echo, context);
    return 0;
}

static void trigger(struct avr_irq_t *irq, uint32_t level, void *context)
{
    struct fixture *f = context;
    unsigned int high = level & 1u;
    (void)irq;
    if (!f->trigger && high) f->trigger_start = f->avr->cycle;
    if (f->trigger && !high) {
        assert(f->avr->cycle - f->trigger_start >= 10 * CYCLES_PER_US);
        f->pings++;
        if (f->pings != 2u) avr_cycle_timer_register_usec(f->avr, 250, start_echo, f);
    }
    f->trigger = high;
}

static void serial_output(struct avr_irq_t *irq, uint32_t byte, void *context)
{
    struct fixture *f = context;
    (void)irq;
    assert(f->length < sizeof f->console - 1);
    f->console[f->length++] = (char)byte;
    f->console[f->length] = '\0';
    if (byte == '\n') f->lines++;
}

static void check(const struct fixture *f)
{
    char console[sizeof f->console];
    const char *line;
    int i, readings[6] = {240, 172, -2, -2, -4, -3};
    memcpy(console, f->console, sizeof console);
    line = strtok(console, "\n");
    if (f->lines != 6 || f->requests != 3 || f->pings != 3)
        fprintf(stderr, "Sensing fixtures DHT=%u sonar=%u, UART lines=%u:\n%s",
                f->requests, f->pings, f->lines, f->console);
    assert(f->lines == 6 && f->requests == 3 && f->pings == 3);
    for (i = 0; i < 6; ++i) {
        int a, rh, count;
        const char *tail;
        assert(line);
        tail = strchr(line, ':'); /* CrispBASIC label or Pascal T/D tag. */
        if (tail) ++tail;
        else tail = line + 1;
        if (i == 0) {
            count = sscanf(tail, " %d / %d", &a, &rh);
            if (count != 2 || a != readings[i] || rh != 550)
                fprintf(stderr, "DHT11 success expected, native UART: %s\n", line);
            assert(count == 2 && a == readings[i] && rh == 550);
        } else {
            count = sscanf(tail, " %d", &a);
            if (count != 1 || (i == 1 ? a < 169 || a > 175 : a != readings[i]))
                fprintf(stderr, "Unexpected native UART line %d: %s\n", i + 1, line);
            assert(count == 1 && (i == 1 ? a >= 169 && a <= 175 : a == readings[i]));
        }
        line = strtok(NULL, "\n");
    }
}

int main(int argc, char **argv)
{
    struct fixture f = {0};
    avr_ioport_external_t external = {'D', DHT_DATA | (1u << 3), DHT_DATA};
    ihex_chunk_p chunks = NULL;
    avr_irq_t *uart, *trig, *ddr;
    uint32_t flags = 0;
    int count, i;
    if (argc != 2) {
        fputs("Usage: uno-kit-sensing-native PATH_TO_FIRMWARE.hex\n", stderr);
        return 2;
    }
    count = read_ihex_chunks(argv[1], &chunks);
    assert(count > 0);
    f.avr = avr_make_mcu_by_name("atmega328p");
    assert(f.avr && avr_init(f.avr) == 0);
    f.avr->frequency = 16000000;
    for (i = 0; i < count; ++i) avr_loadcode(f.avr, chunks[i].data, chunks[i].size, chunks[i].baseaddr);
    free_ihex_chunks(chunks);
    avr_ioctl(f.avr, AVR_IOCTL_UART_SET_FLAGS('0'), &flags);
    avr_ioctl(f.avr, AVR_IOCTL_IOPORT_SET_EXTERNAL('D'), &external);
    uart = avr_io_getirq(f.avr, AVR_IOCTL_UART_GETIRQ('0'), UART_IRQ_OUTPUT);
    trig = avr_io_getirq(f.avr, AVR_IOCTL_IOPORT_GETIRQ('D'), IOPORT_IRQ_PIN2);
    ddr = avr_io_getirq(f.avr, AVR_IOCTL_IOPORT_GETIRQ('D'), IOPORT_IRQ_DIRECTION_ALL);
    f.data = avr_io_getirq(f.avr, AVR_IOCTL_IOPORT_GETIRQ('D'), IOPORT_IRQ_PIN7);
    f.echo = avr_io_getirq(f.avr, AVR_IOCTL_IOPORT_GETIRQ('D'), IOPORT_IRQ_PIN3);
    assert(uart && trig && ddr && f.data && f.echo);
    avr_irq_register_notify(uart, serial_output, &f);
    avr_irq_register_notify(trig, trigger, &f);
    avr_irq_register_notify(ddr, direction, &f);
    while (f.lines < 6 && f.avr->cycle < 115200000u) {
        int state = avr_run(f.avr);
        assert(state != cpu_Done && state != cpu_Crashed);
    }
    check(&f);
    avr_terminate(f.avr);
    return 0;
}
