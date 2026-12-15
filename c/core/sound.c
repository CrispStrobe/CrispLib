/* SPDX-License-Identifier: MIT */
#include "crisp/sound.h"

int crisp_sound_window_begin(struct crisp_sound_window *window, unsigned int samples,
                              unsigned int trigger, unsigned int release)
{
    if (!window || samples < 2 || samples > CRISP_SOUND_MAX_SAMPLES || release >= trigger)
        return CRISP_SOUND_ERROR;
    window->samples = samples;
    window->trigger = trigger;
    window->release = release;
    window->count = 0;
    window->ready = window->active = 0;
    return 0;
}

int crisp_sound_window_push(struct crisp_sound_window *window, unsigned int sample)
{
    if (!window || !window->samples) return CRISP_SOUND_ERROR;
    if (!window->count) {
        window->minimum = sample;
        window->maximum = sample;
    } else {
        if (sample < window->minimum) window->minimum = sample;
        if (sample > window->maximum) window->maximum = sample;
    }
    window->count++;
    if (window->count < window->samples) return CRISP_SOUND_WAIT;
    window->peak = window->maximum - window->minimum;
    window->count = 0;
    window->ready = 1;
    if (!window->active && window->peak >= window->trigger) {
        window->active = 1;
        return CRISP_SOUND_START;
    }
    if (window->active && window->peak <= window->release) {
        window->active = 0;
        return CRISP_SOUND_END;
    }
    return CRISP_SOUND_WINDOW;
}

int crisp_sound_window_peak(const struct crisp_sound_window *window, unsigned int *peak)
{
    if (!window || !window->ready || !peak) return CRISP_SOUND_ERROR;
    *peak = window->peak;
    return 0;
}

int crisp_sound_window_active(const struct crisp_sound_window *window)
{
    if (!window || !window->ready) return CRISP_SOUND_ERROR;
    return window->active;
}

int crisp_sound_comparator(int level, int active_high)
{
    if ((level != 0 && level != 1) || (active_high != 0 && active_high != 1))
        return CRISP_SOUND_ERROR;
    return level == active_high;
}
