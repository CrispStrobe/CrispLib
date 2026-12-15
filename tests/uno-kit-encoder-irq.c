/* SPDX-License-Identifier: MIT */
/* AVR firmware fixture for replay-uno-kit-encoder-irq.mjs. */
#include <crisp/uno_kit_controls.h>
#include <crisp/uno_kit_language.h>

#define REG8(address) (*(volatile unsigned char *)(address))
#define DIRECTION_B REG8(0x24)
#define OUTPUT_B REG8(0x25)
#define STATUS_REGISTER REG8(0x5f)
#define PCINT_CONTROL REG8(0x68)
#define PCINT_MASK_B REG8(0x6b)
#define GLOBAL_INTERRUPTS 0x80
#define SNAPSHOT_MARKER 0x20

static void field(int value)
{
    clkitput(' ');
    clkitprint(value);
}

static void report(int tag, int phase, int a, int b, int c)
{
    clkitput(tag);
    field(phase);
    field(a);
    field(b);
    field(c);
    clkitput('\n');
}

static void mark(int phase)
{
    clkitput('W');
    field(phase);
    clkitput('\n');
}

static void busy(int ms)
{
    int i;
    for (i = 0; i < ms; ++i) {
        clkeypadscan();
        clkitwait(1);
    }
}

static void sample(int phase)
{
    int position = clencoderposition();
    int delta = clencoderpoll();
    int idle = clencoderpoll();
    report('R', phase, position, delta, idle);
}

static void window(int phase)
{
    mark(phase);
    busy(5);
    sample(phase);
}

static void switch_window(int phase)
{
    int start, early, settled;
    mark(phase);
    busy(5);
    clencoderpoll();
    start = clencoderbutton();
    busy(10);
    clencoderpoll();
    early = clencoderbutton();
    busy(12);
    clencoderpoll();
    settled = clencoderbutton();
    report('B', phase, start, early, settled);
}

int main(void)
{
    unsigned char saved, mask, control;
    int before, result, after, reset;

    report('I', 0, clencoderpoll(), clencoderbutton(), clencodercapture(1));
    if (clkeypadbegin(5) || clencoderbegin(4)) return 1;

    /* An existing PCINT0 owner survives a failed attempt to acquire it. */
    mask = PCINT_MASK_B;
    control = PCINT_CONTROL;
    PCINT_MASK_B = 1;
    PCINT_CONTROL = control | 1;
    result = clencodercapture(1);
    report('I', 1, result, PCINT_MASK_B, PCINT_CONTROL & 1);
    PCINT_CONTROL = control;
    PCINT_MASK_B = mask;
    if (clencodercapture(1)) return 2;
    report('I', 2, clencodercapture(2), (STATUS_REGISTER & GLOBAL_INTERRUPTS) != 0, 0);

    window(1);                    /* Three forward detents and one reverse. */
    window(2);                    /* Both directions cancel between polls. */
    window(3);                    /* Reverse by two detents. */
    window(4);                    /* Two of four edges form a partial detent. */
    reset = clencoderreset(255);
    report('I', 3, reset, clencoderposition(), clencoderpoll());
    window(5);                    /* Reset discarded the partial detent. */
    window(6);                    /* A complete detent crosses 255 -> 256. */
    window(7);                    /* A two-bit transition discards partial movement. */

    if (clencoderbegin(2)) return 3;
    window(8);                    /* Begin returns to compatibility polling. */
    if (clencodercapture(1)) return 4;
    window(9);                    /* Four edges are two detents. */
    if (clencoderbegin(1) || clencodercapture(1)) return 5;
    window(10);                   /* Four reverse edges are four detents. */

    if (clencoderreset(32766)) return 6;
    window(11);
    window(12);                   /* Position stays at 32767 instead of wrapping. */

    /* Leave one edge pending through Position and Reset with interrupts
     * masked by the caller. Reset establishes a new input baseline. */
    saved = STATUS_REGISTER;
    STATUS_REGISTER = saved & (unsigned char)~GLOBAL_INTERRUPTS;
    mark(13);
    busy(5);
    before = clencoderposition();
    result = clencoderreset(100);
    after = clencoderposition();
    report('M', 13, before, result, after);
    report('I', 4, (STATUS_REGISTER & GLOBAL_INTERRUPTS) != 0, 0, 0);
    STATUS_REGISTER = saved;
    window(14);

    if (clencodercapture(0)) return 7;
    window(15);                   /* A complete turn window goes unobserved by Poll. */
    window(16);                   /* A single edge still produces a polling event. */
    sample(0);                    /* Poll already applied that edge to Position. */
    if (clencodercapture(1)) return 8;
    switch_window(17);
    switch_window(18);

    /* A PB5 strobe lets the replay schedule an edge while Position has
     * masked interrupts. A detent then changes both bytes of the result. */
    if (clencoderreset(255)) return 9;
    DIRECTION_B |= SNAPSHOT_MARKER;
    mark(19);
    OUTPUT_B |= SNAPSHOT_MARKER;
    before = clencoderposition();
    OUTPUT_B &= (unsigned char)~SNAPSHOT_MARKER;
    busy(1);
    after = clencoderposition();
    result = clencoderpoll();
    report('A', 19, before, after, result);
    report('E', 0, clencoderposition(), clencoderpoll(), clencoderbutton());
    return 0;
}
