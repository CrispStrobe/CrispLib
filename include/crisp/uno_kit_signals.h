/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_SIGNALS_H
#define CRISP_UNO_KIT_SIGNALS_H

/* Flat integer Uno R3/classic Nano interface. The buzzer and relay each
 * use one distinct D2-D13 pin. active_high is 0 or 1. Begin latches the
 * inactive level before enabling the output. Use an external pull resistor
 * to keep a relay driver inactive during reset, before firmware starts. */
#define CRISP_SIGNALS_CONFIG (-1)
#define CRISP_SIGNALS_TIMEOUT (-2)
#define CRISP_SIGNALS_BUZZER 1
#define CRISP_SIGNALS_RELAY 2

int clbuzzerbegin(int pin, int active_high);
/* Drive an active (self-oscillating) buzzer on or off. */
int clbuzzerset(int enabled);
int clbuzzersilence(void);
/* Passive buzzer square wave, 20..5000 Hz, 1..2000 ms. This blocks in the
 * foreground and leaves the output inactive, including on timeout. */
int clbuzzertone(int frequency, int milliseconds);

int clrelaybegin(int pin, int active_high);
int clrelayset(int enabled);
/* Drive an external relay driver active for 1..5000 ms, then inactive.
 * This blocks in the foreground and falls back to inactive on timeout. */
int clrelaypulse(int milliseconds);

/* Start a timed output and return immediately. Starting again replaces
 * that channel's schedule. Limits match the blocking tone and relay calls.
 * BuzzerStart drives an active buzzer for 1..5000 ms.
 * BuzzerSilence and RelayCancel cancel and drive inactive immediately. */
int clbuzzerstart(int milliseconds);
int clbuzzertonestart(int frequency, int milliseconds);
int clrelaypulsestart(int milliseconds);
int clrelaycancel(void);

/* Service pending outputs. Returns a mask of the channels still scheduled,
 * 0 when idle, or CONFIG if Timer 1 changed mode and outputs were cancelled.
 * Service at intervals shorter than 32768 us (one Timer 1 wrap). For a clean
 * passive tone, poll much faster than its half-period. Missed edges are
 * skipped and the tone resumes in its current phase. */
int clsignalspoll(void);

/* Calls other than Poll return 0 on success or a named negative result. Timed calls use
 * the native kit's normal Timer 1 time base at 16 MHz / 8. They do not
 * change that timer or install interrupts. */
#endif
