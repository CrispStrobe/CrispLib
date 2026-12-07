/* SPDX-License-Identifier: MIT */
extern unsigned long _init_data, _ram_data, _end_data, _bss, _end_bss;
extern int crisp_stm32f030_circuit_init(void);
int service_init(void)
{
    volatile unsigned long *dst;
    const unsigned long *src = &_init_data;
    for (dst = &_ram_data; dst != &_end_data; ) *dst++ = *src++;
    for (dst = &_bss; dst != &_end_bss; ) *dst++ = 0;
    return crisp_stm32f030_circuit_init();
}
