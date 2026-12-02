#!/usr/bin/env python3
"""Generate the lab's WAV files (8 kHz, 16-bit mono, FreeSWITCH plays them
with mod_native_file / mod_sndfile).

Each far-end "phone" gets its own signature tone, so a recording can be
traced back to the leg that produced it (the demo runs a Goertzel detector
on the recorded audio and expects that exact frequency).

    python3 gen_sounds.py [outdir]
"""
import math
import os
import struct
import sys
import wave

RATE = 8000
AMP = 0.35


def write_tone(path, freq, seconds, duty=0.5):
    """A tone that is on for `duty` of every second, off for the rest."""
    frames = bytearray()
    for i in range(int(RATE * seconds)):
        phase_in_second = i % RATE
        on = phase_in_second < RATE * duty
        # 5 ms ramps at the edges of each burst keep the clicks down
        edge = int(RATE * 0.005)
        gain = 1.0
        if phase_in_second < edge:
            gain = phase_in_second / edge
        elif duty * RATE - edge < phase_in_second < duty * RATE:
            gain = (duty * RATE - phase_in_second) / edge
        v = AMP * gain * math.sin(2 * math.pi * freq * i / RATE) if on else 0.0
        frames += struct.pack("<h", int(v * 32767))
    _save(path, frames)


def write_beeps(path, freq, count, gap=0.35, beep=0.25):
    """IVR prompt: `count` short beeps separated by silence."""
    frames = bytearray()
    total = int(RATE * (count * (beep + gap) + 0.3))
    for i in range(total):
        t = i / RATE
        in_beep = (t % (beep + gap)) < beep and t < count * (beep + gap)
        v = AMP * math.sin(2 * math.pi * freq * i / RATE) if in_beep else 0.0
        frames += struct.pack("<h", int(v * 32767))
    _save(path, frames)


def _save(path, frames):
    with wave.open(path, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(RATE)
        w.writeframes(bytes(frames))
    print("%-24s %6d bytes" % (os.path.basename(path), os.path.getsize(path)))


def main():
    out = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(os.path.abspath(__file__))
    os.makedirs(out, exist_ok=True)
    p = lambda name: os.path.join(out, name)  # noqa: E731
    # far-end phones: 440 Hz, 480 Hz, 620 Hz
    write_tone(p("tone_1000.wav"), 440, 4)
    write_tone(p("tone_1001.wav"), 480, 4)
    write_tone(p("tone_1002.wav"), 620, 4)
    # the remote caller of an inbound call: 350 Hz
    write_tone(p("tone_caller.wav"), 350, 4)
    # IVR prompt
    write_beeps(p("prompt.wav"), 800, 2)


if __name__ == "__main__":
    main()
