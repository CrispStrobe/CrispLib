/* SPDX-License-Identifier: MIT */
#ifndef CRISP_SOUND_H
#define CRISP_SOUND_H

#define CRISP_SOUND_MAX_SAMPLES 256u

struct crisp_sound_window {
    unsigned int samples, count, minimum, maximum, peak, trigger, release;
    unsigned char ready, active;
};

enum crisp_sound_event {
    CRISP_SOUND_ERROR = -1,
    CRISP_SOUND_WAIT = 0,
    CRISP_SOUND_WINDOW = 1,
    CRISP_SOUND_START = 2,
    CRISP_SOUND_END = 3
};

/* Start zero-initialized. Each window holds 2..256 externally paced samples.
 * Enter the active state at peak >= trigger, leave at peak <= release. Require
 * release < trigger. Both thresholds use the ADC's native sample units. */
int crisp_sound_window_begin(struct crisp_sound_window *window, unsigned int samples,
                              unsigned int trigger, unsigned int release);
/* Feed one unsigned ADC sample. A returned WINDOW, START or END means a
 * peak-to-peak result is available. The next sample starts a new window. */
int crisp_sound_window_push(struct crisp_sound_window *window, unsigned int sample);
/* Last complete peak-to-peak value, in ADC counts. Error until a window completes. */
int crisp_sound_window_peak(const struct crisp_sound_window *window, unsigned int *peak);
/* 1 active, 0 quiet, or -1 before the first full window. */
int crisp_sound_window_active(const struct crisp_sound_window *window);
/* Normalize the module's digital comparator output. Both arguments are 0 or 1. */
int crisp_sound_comparator(int level, int active_high);

#endif
