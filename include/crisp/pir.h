/* SPDX-License-Identifier: MIT */
#ifndef CRISP_PIR_H
#define CRISP_PIR_H

#define CRISP_PIR_HCSR501_WARMUP_MS 60000UL

struct crisp_pir {
    unsigned long started_ms, warmup_ms;
    unsigned char initialized, ready, high;
};

enum crisp_pir_event {
    CRISP_PIR_ERROR = -1,
    CRISP_PIR_NONE = 0,
    CRISP_PIR_MOTION_START = 1,
    CRISP_PIR_MOTION_END = 2
};

/* Start zero-initialized. Call begin when the sensor powers on, or later
 * to wait from a known point. A warm-up of zero is useful after a module
 * has stabilized. Pass readings from a monotonic unsigned millisecond clock;
 * time differences tolerate a clock wrap. */
int crisp_pir_begin(struct crisp_pir *pir, unsigned long now_ms, unsigned long warmup_ms);
/* Sample the module's digital OUT. Invalid inputs return ERROR without
 * changing state. The first trusted sample establishes a level; only later
 * changes produce START or END. No edges are emitted during warm-up. */
int crisp_pir_update(struct crisp_pir *pir, int level, unsigned long now_ms);
/* Ready is 0 or 1. Level is 0 or 1 after the first trusted sample, otherwise -1. */
int crisp_pir_ready(const struct crisp_pir *pir);
int crisp_pir_level(const struct crisp_pir *pir);

#endif
