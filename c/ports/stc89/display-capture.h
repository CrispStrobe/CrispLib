/* SPDX-License-Identifier: MIT */
#ifndef CRISP_STC89_DISPLAY_CAPTURE_H
#define CRISP_STC89_DISPLAY_CAPTURE_H

/* active, length, then up to sixteen printable bytes. The ACK UART hook
 * does not call C or I²C. Restore uses the ordinary application stack. */
unsigned char crisp_stc89_display_capture[18];

static void begin_capture(void)
{
    crisp_stc89_display_capture[1] = 0;
    crisp_stc89_display_capture[0] = 1;
}

static unsigned char end_capture(void)
{
    crisp_stc89_display_capture[0] = 0;
    return crisp_stc89_display_capture[1];
}

#endif
