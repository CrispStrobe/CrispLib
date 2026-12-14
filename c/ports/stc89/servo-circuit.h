/* SPDX-License-Identifier: MIT */
/* Timer 0 owns the frame; Timer 1 remains configured for the UART. */
#ifdef __SDCC_mcs51
__xdata
#endif
unsigned char crisp_stc89_servo_frame[4];
extern void crisp_stc89_servo_transfer(void);

int clcircuit(int service, int a, int b, int c, int d)
{
    if (service != CL_CIRCUIT_SERVO || a != 0 || b < 1 || b > 2 || c < 1 || c > 1000 || d)
        return -1;

    crisp_stc89_servo_frame[0] = (unsigned char)b;
    crisp_stc89_servo_frame[1] = (unsigned char)c;
    crisp_stc89_servo_frame[2] = (unsigned char)((unsigned)c >> 8);
    crisp_stc89_servo_transfer();
    return crisp_stc89_servo_frame[3] ? -2 : 0;
}
