/* SPDX-License-Identifier: MIT */
/* Optional simavr replay. Run with the native BASIC or Pascal signals HEX;
 * pass --active-low if RelayBegin uses polarity 0 instead of polarity 1. */
#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include <avr_ioport.h>
#include <avr_uart.h>
#include <sim_avr.h>
#include <sim_hex.h>
#include <sim_io.h>
#include <sim_irq.h>

#define CYCLES_PER_MS 16000u
#define MAX_EDGES 140

struct line {
    avr_t *avr;
    avr_cycle_count_t edges[MAX_EDGES];
    unsigned int high, count;
};

struct console {
    unsigned int length;
    char text[256];
};

static void output(struct avr_irq_t *irq, uint32_t byte, void *context)
{
    struct console *console = context;
    (void)irq;
    assert(console->length < sizeof console->text - 1);
    console->text[console->length++] = (char)byte;
    console->text[console->length] = '\0';
}

static void change(struct avr_irq_t *irq, uint32_t value, void *context)
{
    struct line *line = context;
    unsigned int high = value & 1u;
    (void)irq;
    if (line->high != high) {
        assert(line->count < MAX_EDGES);
        line->edges[line->count++] = line->avr->cycle;
        line->high = high;
    }
}

static void set_line(struct line *line, avr_t *avr, char port, unsigned int pin)
{
    avr_irq_t *irq = avr_io_getirq(avr, AVR_IOCTL_IOPORT_GETIRQ(port), (int)pin);
    assert(irq);
    line->avr = avr;
    avr_irq_register_notify(irq, change, line);
}

static void check_duration(avr_cycle_count_t from, avr_cycle_count_t to, unsigned int ms)
{
    avr_cycle_count_t elapsed = to - from;
    if (elapsed < (ms - 1u) * CYCLES_PER_MS || elapsed > (ms + 3u) * CYCLES_PER_MS)
        fprintf(stderr, "Expected %u ms, observed %.3f ms\n", ms, (double)elapsed / CYCLES_PER_MS);
    assert(elapsed >= (ms - 1u) * CYCLES_PER_MS && elapsed <= (ms + 3u) * CYCLES_PER_MS);
}

static void check(const struct line *active, const struct line *passive, const struct line *relay, int inactive)
{
    unsigned int i;
    if (active->count != 2 || passive->count != 120 || relay->count != 4)
        fprintf(stderr, "Signal edges: active %u, passive %u, relay %u\n",
                active->count, passive->count, relay->count);
    assert(active->count == 2 && !active->high);
    assert(passive->count == 120 && !passive->high);
    assert(relay->count == 4 && relay->high == (unsigned int)inactive);
    check_duration(active->edges[0], active->edges[1], 40);
    for (i = 1; i < passive->count; ++i) {
        avr_cycle_count_t spacing = passive->edges[i] - passive->edges[i - 1];
        if (spacing < 7600 || spacing > 8400)
            fprintf(stderr, "Tone edge %u followed its predecessor by %llu cycles\n",
                    i, (unsigned long long)spacing);
        assert(spacing >= 7600 && spacing <= 8400);
    }
    assert(passive->edges[0] >= active->edges[1]);
    assert(relay->edges[0] >= passive->edges[119]);
    check_duration(relay->edges[0], relay->edges[1], 50);
    check_duration(relay->edges[1], relay->edges[2], 20);
    check_duration(relay->edges[2], relay->edges[3], 30);
}

int main(int argc, char **argv)
{
    struct line active = {0}, passive = {0}, relay = {0};
    struct console console = {0};
    avr_ioport_external_t external = {'B', 1, 1};
    ihex_chunk_p chunks = NULL;
    avr_t *avr;
    avr_irq_t *uart;
    uint32_t flags = 0;
    int count, i, inactive = argc == 3 && strcmp(argv[2], "--active-low") == 0;
    if (argc != 2 && !inactive) {
        fputs("Usage: uno-kit-signals-native FIRMWARE.hex [--active-low]\n", stderr);
        return 2;
    }
    count = read_ihex_chunks(argv[1], &chunks);
    assert(count > 0);
    avr = avr_make_mcu_by_name("atmega328p");
    assert(avr && avr_init(avr) == 0);
    avr->frequency = 16000000;
    for (i = 0; i < count; ++i) avr_loadcode(avr, chunks[i].data, chunks[i].size, chunks[i].baseaddr);
    free_ihex_chunks(chunks);
    avr_ioctl(avr, AVR_IOCTL_UART_SET_FLAGS('0'), &flags);
    if (inactive) {
        avr_irq_t *pin = avr_io_getirq(avr, AVR_IOCTL_IOPORT_GETIRQ('B'), IOPORT_IRQ_PIN0);
        avr_ioctl(avr, AVR_IOCTL_IOPORT_SET_EXTERNAL('B'), &external);
        avr_raise_irq(pin, 1);
        relay.high = 1;
    }
    uart = avr_io_getirq(avr, AVR_IOCTL_UART_GETIRQ('0'), UART_IRQ_OUTPUT);
    assert(uart);
    avr_irq_register_notify(uart, output, &console);
    set_line(&active, avr, 'D', 6);
    set_line(&passive, avr, 'D', 5);
    set_line(&relay, avr, 'B', 0);
    while (avr->cycle < 280u * CYCLES_PER_MS) {
        int state = avr_run(avr);
        assert(state != cpu_Crashed);
        if (state == cpu_Done) break;
    }
    if (!strstr(console.text, "Signals ready") && !strstr(console.text, "S 0"))
        fprintf(stderr, "Unexpected signal firmware output: %s\n", console.text);
    assert(strstr(console.text, "Signals ready") || strstr(console.text, "S 0"));
    check(&active, &passive, &relay, inactive);
    avr_terminate(avr);
    return 0;
}
