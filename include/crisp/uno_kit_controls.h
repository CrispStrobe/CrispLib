/* SPDX-License-Identifier: MIT */
#ifndef CRISP_UNO_KIT_CONTROLS_H
#define CRISP_UNO_KIT_CONTROLS_H

/* Native Uno kit controls. All timings use the kit runtime's 2 MHz Timer 1.
 * These are integer C exports for the Pascal and CrispBASIC bindings. */
int clparallellcdbegin(void);
/* Clear resets the cursor and display offset and restores increment mode.
 * It preserves the autoscroll setting. Home preserves both flags and text. */
int clparallellcdclear(void);
int clparallellcdhome(void);
int clparallellcdlefttoright(void);
int clparallellcdrighttoleft(void);
int clparallellcdautoscroll(int enabled); /* 0 disabled, 1 enabled */
int clparallellcdcursor(int column, int row);
int clparallellcdput(int byte);
int clparallellcdtext(const char *text, int length);
int clparallellcdcommand(int byte);

int clstepperbegin(int half_steps_per_second);
int clstepperspeed(int half_steps_per_second);
int clsteppermoveto(int position);
int clstepperposition(void);
int clsteppermoving(void);
int clstepperrun(void); /* -1 unavailable, 0 no step due, 1 advanced */
int clstepperstop(void);
int clstepperrelease(void);

int clkeypadbegin(int debounce_ms);
/* Use after begin. Zero disables hold events. Positive milliseconds start
 * at a debounced press. Reconfiguring or an ambiguous scan restarts pending
 * hold timers. Poll faster than the 32.768 ms Timer 1 wrap interval. */
int clkeypadhold(int hold_ms);
int clkeypadscan(void); /* -1 unavailable, 0 no event, 1 an event occurred */
int clkeypadstate(int index); /* 0 up, 1 down, 2 pressed, 3 released, 4 hold */
int clkeypadchar(int index); /* ASCII for the standard 4x4 kit layout */

int clencoderbegin(int edges_per_detent);
int clencoderpoll(void); /* -2 unavailable, -1 reverse, 0 idle, 1 forward */
int clencoderposition(void);
int clencoderreset(int position);
int clencoderbutton(void); /* -1 unavailable, 0 up, 1 down */

#endif
