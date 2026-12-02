package main

// Audio content verification for the recording scenario: a Goertzel filter
// confirms the far end's signature tone is really in the recorded file, and
// DTMF events are cross-checked with the digits sent.

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"time"
)

// readWavMono8k decodes an 8 kHz 16-bit mono WAV and returns the samples.
func readWavMono8k(path string) ([]float64, int, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, 0, err
	}
	if len(b) < 44 || string(b[0:4]) != "RIFF" || string(b[8:12]) != "WAVE" {
		return nil, 0, fmt.Errorf("%s: not a RIFF/WAVE file", path)
	}
	// walk the chunks to the data chunk (FS may prepend LIST/fact chunks)
	pos := 12
	var fmtSize int
	var fmtTag, channels, rate, bits int
	data := []byte{}
	for pos+8 <= len(b) {
		id := string(b[pos : pos+4])
		size := int(binary.LittleEndian.Uint32(b[pos+4 : pos+8]))
		body := b[pos+8 : min(pos+8+size, len(b))]
		switch id {
		case "fmt ":
			if len(body) >= 16 {
				fmtTag = int(binary.LittleEndian.Uint16(body[0:2]))
				channels = int(binary.LittleEndian.Uint16(body[2:4]))
				rate = int(binary.LittleEndian.Uint32(body[4:8]))
				bits = int(binary.LittleEndian.Uint16(body[14:16]))
				fmtSize = size
			}
		case "data":
			data = body
		}
		pos += 8 + size + (size & 1) // chunks are word-aligned
	}
	if fmtTag != 1 || channels != 1 || rate != 8000 || bits != 16 {
		return nil, 0, fmt.Errorf("%s: expected PCM 16-bit mono 8k, got tag=%d ch=%d rate=%d bits=%d (fmt chunk %d bytes, data %d bytes)",
			path, fmtTag, channels, rate, bits, fmtSize, len(data))
	}
	n := len(data) / 2
	out := make([]float64, n)
	for i := 0; i < n; i++ {
		v := int16(binary.LittleEndian.Uint16(data[i*2 : i*2+2]))
		out[i] = float64(v) / 32768.0
	}
	return out, rate, nil
}

// goertzelPower returns the normalized power of `freq` over the samples.
func goertzelPower(samples []float64, freq float64, rate int) float64 {
	const block = 2048 // 256 ms
	if len(samples) < block {
		return 0
	}
	nBlocks := 0
	total := 0.0
	for off := 0; off+block <= len(samples); off += block {
		w := 2 * math.Pi * freq / float64(rate)
		coeff := 2 * math.Cos(w)
		var s0, s1, s2 float64
		for i := off; i < off+block; i++ {
			s0 = samples[i] + coeff*s1 - s2
			s2 = s1
			s1 = s0
		}
		power := s1*s1 + s2*s2 - coeff*s1*s2
		total += power / block
		nBlocks++
	}
	return total / float64(nBlocks)
}

// strongestTone reports which of the candidate frequencies dominates.
func strongestTone(samples []float64, rate int, candidates []float64) (float64, float64) {
	best, bestP := 0.0, -1.0
	for _, f := range candidates {
		p := goertzelPower(samples, f, rate)
		if p > bestP {
			best, bestP = f, p
		}
	}
	return best, bestP
}

// RecordingCheck summarizes one recorded file.
type RecordingCheck struct {
	Path     string
	Duration time.Duration
	// detected dominant tone frequency (0 = none above the noise floor)
	ToneHz    float64
	TonePower float64
	Noise     float64
	Err       error
}

// checkRecording analyzes the recorded audio. wantToneHz==0 only checks that
// audio was recorded at all.
func checkRecording(path string, wantToneHz float64) RecordingCheck {
	rc := RecordingCheck{Path: path}
	samples, rate, err := readWavMono8k(path)
	if err != nil {
		rc.Err = err
		return rc
	}
	rc.Duration = time.Duration(int64(float64(len(samples))/float64(rate)*1e9))
	// the far phones' signature tones plus a few distractors
	candidates := []float64{350, 440, 480, 620, 697, 1209, 1336}
	if len(samples) < 4096 {
		rc.Err = fmt.Errorf("recording too short: %d samples (%s)", len(samples), rc.Duration)
		return rc
	}
	f, p := strongestTone(samples, rate, candidates)
	// reference: power a few hundred Hz away is the noise floor
	noise := goertzelPower(samples, 950, rate)
	rc.ToneHz, rc.TonePower, rc.Noise = f, p, noise
	if p < 10*noise || p < 1e-5 {
		rc.ToneHz = 0
	}
	if wantToneHz > 0 && rc.ToneHz != wantToneHz {
		rc.Err = fmt.Errorf("dominant tone %.0f Hz, want %.0f Hz (power %.3g vs noise %.3g)", rc.ToneHz, wantToneHz, p, noise)
	}
	return rc
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
