/* SPDX-License-Identifier: MIT */
#include "crisp/pir.h"

static int warmup_complete(const struct crisp_pir *pir, unsigned long now_ms)
{
    return now_ms - pir->started_ms >= pir->warmup_ms;
}

int crisp_pir_begin(struct crisp_pir *pir, unsigned long now_ms, unsigned long warmup_ms)
{
    if (!pir) return CRISP_PIR_ERROR;
    pir->started_ms = now_ms;
    pir->warmup_ms = warmup_ms;
    pir->ready = 0;
    pir->high = 0;
    pir->initialized = 1;
    return CRISP_PIR_NONE;
}

int crisp_pir_update(struct crisp_pir *pir, int level, unsigned long now_ms)
{
    if (!pir || !pir->initialized || (level != 0 && level != 1)) return CRISP_PIR_ERROR;
    if (!pir->ready) {
        if (!warmup_complete(pir, now_ms)) return CRISP_PIR_NONE;
        pir->high = (unsigned char)level;
        pir->ready = 1;
        return CRISP_PIR_NONE;
    }
    if (level == pir->high) return CRISP_PIR_NONE;
    pir->high = (unsigned char)level;
    return level ? CRISP_PIR_MOTION_START : CRISP_PIR_MOTION_END;
}

int crisp_pir_ready(const struct crisp_pir *pir)
{
    return pir && pir->initialized && pir->ready;
}

int crisp_pir_level(const struct crisp_pir *pir)
{
    return crisp_pir_ready(pir) ? pir->high : CRISP_PIR_ERROR;
}
