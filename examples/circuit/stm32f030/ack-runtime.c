/* SPDX-License-Identifier: MIT */
#include <setjmp.h>

void clreport(int status);
#include "stm32-registers.h"
extern int crisp_stm32f030_circuit_init(void);
void stm32_startup(void)
{
    STM32_GPIO_CLOCK |= STM32_GPIO_CLOCK_MASK;
    STM32_USART_CLOCK |= PIN(14);
    GPIO_AF_HIGH |= 1UL << 4;
    GPIO_MODE |= 2UL << 18;
    REG(0x4001380cUL) = STM32_USART1_BRR;
    REG(0x40013800UL) = 9;
    if (crisp_stm32f030_circuit_init()) clreport(1);
}
static void uart_write(const char *text)
{
    while (*text) {
        while (!(REG(0x4001381cUL) & (1UL << 7))) {}
        REG(0x40013828UL) = (unsigned char)*text++;
    }
}
void _exit(int status) { (void)status; for (;;) {} }
void clbcircuit(int *r, const int *d, const int *c, const int *b, const int *a, const int *op)
{
    extern int clcircuit(int, int, int, int, int);
    *r = clcircuit(*op, *a, *b, *c, *d);
}
void clreport(int status)
{
#if defined(CRISP_SENSOR_SNAPSHOTS_EXAMPLE) || defined(CRISP_TCS34725_EXAMPLE)
    char fault[] = "SENSOR FAULT -0\n";
    const char *line = status ? "SENSOR ERROR\n" : "SENSOR OK\n";
    if (status >= -9 && status < 0) {
        fault[14] = '0' - status;
        line = fault;
    }
#elif defined(CRISP_L293D_EXAMPLE)
    const char *line = status ? "MOTOR ERROR\n" : "MOTOR OK\n";
#elif defined(CRISP_SSD1306_CANVAS_EXAMPLE)
    const char *line = status ? "OLED ERROR\n" : "OLED OK\n";
#elif defined(CRISP_LCD20_EXAMPLE)
    const char *line = status ? "LCD ERROR\n" : "LCD OK\n";
#elif defined(CRISP_I2C_PERIPHERALS_EXAMPLE)
    const char *line = status == 2 ? "I2C HELD\n" : status ? "I2C ERROR\n" : "I2C OK\n";
#elif defined(CRISP_GPIO_MOTOR_EXAMPLE)
    const char *line = status ? "GPIO ERROR\n" : "GPIO OK\n";
#else
    const char *line = status ? "BUS ERROR\n" : "BUS OK\n";
#endif
    uart_write(line);
    while (!(REG(0x4001381cUL) & (1UL << 6))) {}
    _exit(status);
}
void clbreport(const int *status) { clreport(*status); }

#if defined(CRISP_LCD20_EXAMPLE) || defined(CRISP_SSD1306_CANVAS_EXAMPLE)
/* ACK BASIC passes a string variable by reference. Its descriptor stores
 * the byte pointer, reference count, and length in that order. */
struct ack_basic_string {
    const char *text;
    int refs;
    int length;
};
#endif

#ifdef CRISP_LCD20_EXAMPLE
#include <crisp/lcd_circuit.h>
void clblcdbegin(int *status, const int *backlight, const int *geometry,
               const int *address, const int *bus)
{
    *status = crisp_lcd_begin(*bus, *address, *geometry, *backlight);
}
void clblcdclear(int *status) { *status = crisp_lcd_clear(); }
void clblcdcursor(int *status, const int *row, const int *column)
{
    *status = crisp_lcd_set_cursor(*column, *row);
}
void clblcdprint(int *status, const struct ack_basic_string *const *message)
{
    const struct ack_basic_string *value = *message;
    *status = value ? crisp_lcd_write(value->text, value->length) : -1;
}
#endif

#ifdef CRISP_SSD1306_CANVAS_EXAMPLE
#include <crisp/ssd1306_circuit.h>
void clboledbegin(int *status, const int *address, const int *bus)
{
    *status = crisp_oled_begin(*bus, *address);
}
void clbsh1106begin(int *status, const int *column, const int *address, const int *bus)
{
    *status = crisp_oled_begin_sh1106(*bus, *address, *column);
}
void clboledfill(int *status, const int *ink) { *status = crisp_oled_fill(*ink); }
void clboledtext(int *status, const int *ink, const struct ack_basic_string *const *message,
    const int *y, const int *x)
{
    const struct ack_basic_string *value = *message;
    *status = value ? crisp_oled_text(*x, *y, value->text, value->length, *ink) : -1;
}
void clboledshow(int *status) { *status = crisp_oled_show(); }
#endif

#ifdef CRISP_L293D_EXAMPLE
#include <crisp/circuit.h>
#include <crisp/l293d_circuit.h>

void clbl293dbegin(int *motor, const int *input2, const int *input1, const int *enable)
{
    *motor = crisp_l293d_begin(*enable, *input1, *input2);
}
void clbl293dforward(int *status, const int *motor) { *status = crisp_l293d_forward(*motor); }
void clbl293dreverse(int *status, const int *motor) { *status = crisp_l293d_reverse(*motor); }
void clbl293dcoast(int *status, const int *motor) { *status = crisp_l293d_coast(*motor); }
void clbl293dbrake(int *status, const int *motor) { *status = crisp_l293d_brake(*motor); }
void clbl293dwait(int *status, const int *milliseconds)
{
    *status = clcircuit(CL_CIRCUIT_WAIT, *milliseconds, 0, 0, 0);
}
#endif

#ifdef CRISP_TCS34725_EXAMPLE
#include <crisp/tcs34725_circuit.h>
void clbtcsbegin(int *status, const int *bus)
{
    *status = crisp_tcs34725_circuit_begin(*bus);
}
void clbtcsreadclear(int *status, int *high, int *low, const int *bus)
{
    long counts = crisp_tcs34725_circuit_read_clear(*bus);
    *status = counts < 0 ? (int)counts : 0;
    *high = counts < 0 ? 0 : (int)(counts / 256L);
    *low = counts < 0 ? 0 : (int)(counts % 256L);
}
#endif

#ifdef CRISP_GPIO_MOTOR_EXAMPLE
void clstep(int phase)
{
    switch (phase) {
    case 1: uart_write("PRESS\n"); break;
    case 2: uart_write("RELEASE\n"); break;
    case 3: uart_write("PWM\n"); break;
    case 4: uart_write("MOTOR\n"); break;
    case 5: uart_write("SERVO\n"); break;
    default: clreport(1);
    }
}
void clbstep(const int *phase) { clstep(*phase); }
#endif

/* Minimal console-only runtime for the qualification programs. The ACK BASIC
 * compiler emits the DATA bytes and the standard EM READ calls. */
#ifdef CRISP_ACK_BASIC_RUNTIME
jmp_buf trpbuf;
int _errsym, _erlsym;
extern const char _datatext[];
static const char *input = _datatext;
void error(int code) { (void)code; clreport(1); }
void _goto_err(void) { error(3); }
void _ini_trp(void) {}
void _setchan(int channel) { if (channel != 0 && channel != -1) error(1); }
void _readint(int *value)
{
    const char *cursor = input;
    int sign = 1;
    unsigned number = 0;
    while (*cursor == ' ' || *cursor == '\t' || *cursor == '\n' || *cursor == ',') ++cursor;
    if (*cursor == '-') { sign = -1; ++cursor; }
    if (*cursor < '0' || *cursor > '9') { error(2); return; }
    do {
        number = number * 10 + (*cursor++ - '0');
        if (number > (sign < 0 ? 32768U : 32767U)) { error(2); return; }
    } while (*cursor >= '0' && *cursor <= '9');
    if (*cursor != '\n' && *cursor != ',' && *cursor != 0) { error(2); return; }
    input = cursor;
    *value = sign * (int)number;
}
#else
void _ini(char **args, int count, void *files, void *main_frame)
{
    (void)args;
    (void)files;
    (void)main_frame;
    /* ACK Pascal implicitly lists input and output. This example uses UART. */
    if (count != 2) clreport(1);
}
#endif
void _hlt(int status) { clreport(status); }
