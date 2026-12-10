"""RESPONSE events: the moment an actuator's hardware actually changed.

Used by mist_relay_control.py and fan_control.py. Design: docs/plans/v4Plan.md
section 3.5.

WHY THE PI STAMPS IT

The backend knows when a command was ASKED and when a report ARRIVED. The
switch happens between the two: up to one poll later, plus launching
mist_trigger.py, plus the network, and minutes later if the backend was
unreachable. Runs that end on the Pi (a timer, startup, shutdown) have no
command at all. Only the Pi knows the moment, so it stamps it right after the
hardware call returns, with the same corrected clock and the same
SYNCED/ESTIMATED rule the sensors use.

WHY A QUEUE

Two changes while the backend is down - ON, then the timer's OFF - must both
arrive with their own times. The events live in the client's state file, so a
restart does not lose them either, and are sent oldest first with the next
state report. Each becomes one actuatorlog row with triggerSource='RESPONSE'.
A re-sent event carries the same timestamp, so the backend absorbs it.

The event shape:

    { actionID | None, state: "ON" | "OFF", pwmDutyPercent?, rpm?, pulseCount?,
      executedAt: <epoch ms>, timeConfidence: "SYNCED" | "ESTIMATED", cause }

rpm and pulseCount are the fan's: the tach reading taken after the change,
attached before the event is sent (see fan_control.py). The mister has none.

`cause` is COMMAND, TIMER, STARTUP, SHUTDOWN or BENCH, and for the fan also
STALL (it stopped turning with duty above 0) or RECOVERED (it turns again).
It is for the journal; the backend does not store it. actionID is the command carried out, None
when the Pi acted on its own.

Every command a client applies gets an event, even one that found the
hardware already in the asked state (a Stop on a mister that is already off).
So a command with no RESPONSE pointing at it is one that never ran.
"""

import time

from .clock import Clock

# A cap, not a target. At one event per switch this is days of a busy mister
# with no backend. Past it the OLDEST are dropped: the newest say what the
# hardware is doing now.
MAX_QUEUED = 500

# The most events one report carries. The backend refuses more than 200.
MAX_PER_REPORT = 100

CAUSES = ("COMMAND", "TIMER", "STARTUP", "SHUTDOWN", "BENCH", "STALL", "RECOVERED")

# No network: refresh() reads the offset the device agent publishes in
# /run/sp_dashboard/clock.json. With no agent it says ESTIMATED, honestly.
_clock = Clock()


def stamp(state, cause, action_id=None, duty=None):
    """An event for a change that has JUST happened. Call it straight after
    the hardware call returns.

    The system time is read first and the published offset applied after, so
    the file read does not land between the switch and its timestamp.
    """
    raw = time.time()
    _clock.refresh()

    event = {
        "actionID": action_id,
        "state": state,
        "executedAt": int(round((raw + _clock.offset) * 1000)),
        "timeConfidence": _clock.confidence,
        "cause": cause,
    }

    if duty is not None:
        event["pwmDutyPercent"] = duty

    return event


def enqueue(queue, event, tag):
    """Add an event, dropping the oldest past MAX_QUEUED."""
    queue.append(event)

    overflow = len(queue) - MAX_QUEUED
    if overflow > 0:
        del queue[:overflow]
        print(f"[{tag}] event queue full - dropped the {overflow} oldest")


def batch(queue):
    """The events to send with the next report, oldest first."""
    return queue[:MAX_PER_REPORT]


def settle(queue, sent, status_code, tag):
    """Apply the backend's answer to a report that carried `sent` events.

    Returns True when the actuator must register again (404: the backend has
    no place for this actuatorID). The events stay queued for that case; they
    go up once it has a place.

      200         clear them
      404         keep them, re-register
      other 4xx   drop them - the same request can never succeed, and keeping
                  it would block every event queued behind it
      5xx         keep them, try again next time
    """
    if status_code == 200:
        del queue[:sent]
        return False

    if status_code == 404:
        return True

    if 400 <= status_code < 500 and sent:
        del queue[:sent]
        print(f"[{tag}] backend refused {sent} event(s) with {status_code} - dropped")

    return False
