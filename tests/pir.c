/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <limits.h>
#include "crisp/pir.h"

int main(void)
{
    struct crisp_pir pir = {0, 0, 0, 0, 0};
    const unsigned long start = ULONG_MAX - 1000UL;
    assert(!crisp_pir_ready(&pir));
    assert(crisp_pir_update(&pir, 1, start) == CRISP_PIR_ERROR);
    assert(crisp_pir_level(&pir) == CRISP_PIR_ERROR);
    assert(crisp_pir_begin(0, start, 0) == CRISP_PIR_ERROR);
    assert(crisp_pir_begin(&pir, start, CRISP_PIR_HCSR501_WARMUP_MS) == CRISP_PIR_NONE);
    assert(crisp_pir_update(&pir, 1, start + 500UL) == CRISP_PIR_NONE);
    assert(crisp_pir_update(&pir, 0, start + 50000UL) == CRISP_PIR_NONE);
    assert(crisp_pir_update(&pir, 1, start + 59999UL) == CRISP_PIR_NONE);
    assert(!crisp_pir_ready(&pir) && crisp_pir_level(&pir) == CRISP_PIR_ERROR);
    assert(crisp_pir_update(&pir, 3, start + 60000UL) == CRISP_PIR_ERROR);
    assert(!crisp_pir_ready(&pir));
    assert(crisp_pir_update(&pir, 1, start + 60000UL) == CRISP_PIR_NONE);
    assert(crisp_pir_ready(&pir) && crisp_pir_level(&pir) == 1);
    assert(crisp_pir_update(&pir, 1, start + 71000UL) == CRISP_PIR_NONE);
    assert(crisp_pir_update(&pir, 0, start + 71001UL) == CRISP_PIR_MOTION_END);
    assert(crisp_pir_level(&pir) == 0);
    assert(crisp_pir_update(&pir, 1, start + 73000UL) == CRISP_PIR_MOTION_START);
    assert(crisp_pir_update(&pir, -1, start + 73001UL) == CRISP_PIR_ERROR);
    assert(crisp_pir_level(&pir) == 1);
    assert(crisp_pir_begin(&pir, start, 0) == CRISP_PIR_NONE);
    assert(!crisp_pir_ready(&pir));
    assert(crisp_pir_update(&pir, 0, start) == CRISP_PIR_NONE);
    assert(crisp_pir_ready(&pir) && crisp_pir_level(&pir) == 0);
    return 0;
}
