/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <string.h>
#include "crisp/technic.h"

struct trace {
    int calls;
    int pins[2];
    int levels[2];
};

static int record(void *context, int pin, int level)
{
    struct trace *trace = context;
    assert(trace->calls < 2);
    trace->pins[trace->calls] = pin;
    trace->levels[trace->calls++] = level;
    return 0;
}

int main(void)
{
    char frame[CRISP_TECHNIC_FRAME_CAPACITY] = {0};
    const int axes[] = {7, -7, 0, 0, 1};
    const int invalid[] = {8, 0, 0, 0};
    struct trace trace = {0, {0, 0}, {0, 0}};

    assert(crisp_technic_frame(frame, sizeof frame, axes, 5) == 8);
    assert(memcmp(frame, "TDOAHHI\n", 8) == 0);
    assert(crisp_technic_frame(frame, sizeof frame, invalid, 4) == 0);
    assert(memcmp(frame, "TDOAHHI\n", 8) == 0);
    assert(crisp_technic_frame(frame, 6, axes, 4) == 0);

    assert(crisp_technic_contact(record, &trace, 4, 5, 1) == 0);
    assert(trace.calls == 2 && trace.pins[0] == 5 && trace.levels[0] == 0);
    assert(trace.pins[1] == 4 && trace.levels[1] == 1);
    trace.calls = 0;
    assert(crisp_technic_contact(record, &trace, 4, 5, -1) == 0);
    assert(trace.calls == 2 && trace.pins[0] == 4 && trace.levels[0] == 0);
    assert(trace.pins[1] == 5 && trace.levels[1] == 1);
    trace.calls = 0;
    assert(crisp_technic_contact(record, &trace, 4, 5, 0) == 0);
    assert(trace.levels[0] == 0 && trace.levels[1] == 0);
    return 0;
}
