/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include "crisp/sound.h"

static int feed(struct crisp_sound_window *window, unsigned int a, unsigned int b)
{
    assert(crisp_sound_window_push(window, a) == CRISP_SOUND_WAIT);
    return crisp_sound_window_push(window, b);
}

int main(void)
{
    struct crisp_sound_window window = {0, 0, 0, 0, 0, 0, 0, 0, 0};
    unsigned int peak = 999, i;
    assert(crisp_sound_window_push(&window, 100) == CRISP_SOUND_ERROR);
    assert(crisp_sound_window_peak(&window, &peak) == CRISP_SOUND_ERROR && peak == 999);
    assert(crisp_sound_window_active(&window) == CRISP_SOUND_ERROR);
    assert(crisp_sound_window_begin(&window, 1, 50, 20) == CRISP_SOUND_ERROR);
    assert(crisp_sound_window_begin(&window, 257, 50, 20) == CRISP_SOUND_ERROR);
    assert(crisp_sound_window_begin(&window, 2, 20, 20) == CRISP_SOUND_ERROR);
    assert(crisp_sound_window_begin(&window, 2, 50, 20) == 0);
    assert(feed(&window, 800, 801) == CRISP_SOUND_WINDOW);
    assert(crisp_sound_window_peak(&window, &peak) == 0 && peak == 1);
    assert(crisp_sound_window_active(&window) == 0);
    assert(feed(&window, 200, 150) == CRISP_SOUND_START);
    assert(crisp_sound_window_peak(&window, &peak) == 0 && peak == 50);
    assert(crisp_sound_window_active(&window) == 1);
    assert(feed(&window, 800, 835) == CRISP_SOUND_WINDOW);
    assert(crisp_sound_window_active(&window) == 1);
    assert(feed(&window, 500, 520) == CRISP_SOUND_END);
    assert(crisp_sound_window_active(&window) == 0);
    assert(crisp_sound_window_begin(&window, 256, 65000u, 1000u) == 0);
    for (i = 0; i < 255; ++i)
        assert(crisp_sound_window_push(&window, 65535u) == CRISP_SOUND_WAIT);
    assert(crisp_sound_window_push(&window, 0) == CRISP_SOUND_START);
    assert(crisp_sound_window_peak(&window, &peak) == 0 && peak == 65535u);
    assert(crisp_sound_comparator(1, 1) == 1 && crisp_sound_comparator(1, 0) == 0);
    assert(crisp_sound_comparator(0, 0) == 1 && crisp_sound_comparator(0, 1) == 0);
    assert(crisp_sound_comparator(-1, 1) == CRISP_SOUND_ERROR);
    assert(crisp_sound_comparator(1, 2) == CRISP_SOUND_ERROR);
    return 0;
}
