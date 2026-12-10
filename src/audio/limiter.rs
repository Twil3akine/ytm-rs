//! An always-on true-peak limiter on everything on its way to the device.
//!
//! It looks a couple of milliseconds ahead (the output runs that much behind), so it's
//! already turned down by the time a peak gets out. Below the ceiling it changes nothing.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

/// Peaks are held here: -1 dBFS, leaving room for the device's own resampling.
const CEILING: f32 = 0.891;
/// Four-point cubic interpolation cannot reach the ceiling from a window this quiet.
const TRUE_PEAK_BYPASS_THRESHOLD: f32 = 0.55;
/// How far ahead it looks, in ms (and how far the output runs behind).
pub const LOOKAHEAD_MS: u32 = 2;
/// How quickly it lets go once the peaks have passed.
const RELEASE_MS: f32 = 100.0;

pub struct Limiter {
    channels: usize,
    /// The last `lookahead` frames, interleaved; the oldest is the next out.
    delay: Vec<f32>,
    at: usize,
    /// The peaks of the frames in `delay`, in falling order from the oldest: the front
    /// is the loudest still to come out.
    peaks: VecDeque<(u64, f32)>,
    frame: u64,
    lookahead: u64,
    /// The loudest sample of the frame coming in.
    peak: f32,
    frame_samples: Vec<f32>,
    history: Vec<[f32; 3]>,
    gain: f32,
    attack: f32,
    release: f32,
}

impl Limiter {
    pub fn new(_on: Arc<AtomicBool>, sample_rate: u32, channels: u16) -> Self {
        let channels = channels.max(1) as usize;
        let lookahead = (sample_rate as u64 * LOOKAHEAD_MS as u64 / 1000).max(2);
        // Down within the lookahead: after it, less than 0.3% of the way is left.
        let attack = 1.0 - (-6.0 / (lookahead - 1) as f32).exp();
        let release = 1.0 - (-1000.0 / (RELEASE_MS * sample_rate.max(1) as f32)).exp();
        Self {
            channels,
            delay: vec![0.0; lookahead as usize * channels],
            at: 0,
            peaks: VecDeque::new(),
            frame: 0,
            lookahead,
            peak: 0.0,
            frame_samples: vec![0.0; channels],
            history: vec![[0.0; 3]; channels],
            gain: 1.0,
            attack,
            release,
        }
    }

    /// Protection stays enabled regardless of whether a caller announces a gain stage.
    pub fn boost(&mut self) {}

    /// One sample in (channel `channel` of the frame), the one from `LOOKAHEAD_MS`
    /// earlier out.
    pub fn process(&mut self, s: f32, channel: usize) -> f32 {
        let out = std::mem::replace(&mut self.delay[self.at], s);
        self.at = if self.at + 1 == self.delay.len() { 0 } else { self.at + 1 };
        self.peak = self.peak.max(s.abs());
        self.frame_samples[channel] = s;
        if channel + 1 >= self.channels {
            self.end_frame();
        }
        (out * self.gain).clamp(-1.0, 1.0)
    }

    fn end_frame(&mut self) {
        let mut peak = std::mem::take(&mut self.peak);
        for channel in 0..self.channels {
            let [p0, p1, p2] = self.history[channel];
            let p3 = self.frame_samples[channel];
            // The absolute Catmull-Rom basis sum is at most 1.25 over [0, 1].
            // Including the existing 1.14 safety factor, a window below 0.55
            // remains well below the 0.891 ceiling, so interpolation is unnecessary.
            if p0.abs() < TRUE_PEAK_BYPASS_THRESHOLD
                && p1.abs() < TRUE_PEAK_BYPASS_THRESHOLD
                && p2.abs() < TRUE_PEAK_BYPASS_THRESHOLD
                && p3.abs() < TRUE_PEAK_BYPASS_THRESHOLD
            {
                self.history[channel] = [p1, p2, p3];
                continue;
            }
            for t in [0.25f32, 0.5, 0.75] {
                let t2 = t * t;
                let t3 = t2 * t;
                let interpolated = 0.5 * ((2.0 * p1)
                    + (-p0 + p2) * t
                    + (2.0 * p0 - 5.0 * p1 + 4.0 * p2 - p3) * t2
                    + (-p0 + 3.0 * p1 - 3.0 * p2 + p3) * t3);
                // Cubic interpolation rounds off narrow near-Nyquist crests; this margin
                // keeps its 4x estimate from understating the reconstructed peak.
                peak = peak.max(interpolated.abs() * 1.14);
            }
            self.history[channel] = [p1, p2, p3];
        }
        while self.peaks.back().is_some_and(|&(_, p)| p <= peak) {
            self.peaks.pop_back();
        }
        self.peaks.push_back((self.frame, peak));
        while self.peaks.front().is_some_and(|&(f, _)| f + self.lookahead <= self.frame) {
            self.peaks.pop_front();
        }
        self.frame += 1;
        let loudest = self.peaks.front().map_or(0.0, |&(_, p)| p);
        let want = if loudest > CEILING { CEILING / loudest } else { 1.0 };
        let k = if want < self.gain { self.attack } else { self.release };
        self.gain += (want - self.gain) * k;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limiter(on: bool) -> Limiter {
        Limiter::new(Arc::new(AtomicBool::new(on)), 48_000, 2)
    }

    /// Runs stereo frames of `f(i)` through, returning what comes out.
    fn run(l: &mut Limiter, frames: usize, f: impl Fn(usize) -> f32) -> Vec<f32> {
        (0..frames).flat_map(|i| [f(i), f(i)]).enumerate().map(|(n, s)| l.process(s, n % 2)).collect()
    }

    fn sine(i: usize, amp: f32) -> f32 {
        amp * (i as f32 * 2.0 * std::f32::consts::PI * 440.0 / 48_000.0).sin()
    }

    #[test]
    fn below_the_ceiling_it_only_delays() {
        let mut l = limiter(true);
        let out = run(&mut l, 4_800, |i| sine(i, 0.6));
        let lag = 96; // 2 ms at 48 kHz
        for i in 0..4_800 - lag {
            assert_eq!(out[(i + lag) * 2], sine(i, 0.6));
        }
    }

    #[test]
    fn a_song_turned_up_twice_keeps_its_peaks_under_the_ceiling() {
        let mut l = limiter(true);
        // A full-scale song turned up 6 dB, and a click out of silence (no warning but the lookahead).
        let out = run(&mut l, 48_000, |i| if i < 24_000 { sine(i, 2.0) } else if i == 30_000 { 2.0 } else { 0.0 });
        let max = out.iter().fold(0.0f32, |m, s| m.max(s.abs()));
        assert!(max <= CEILING * 1.01, "peak {max}");
        // Turned down, not cut off: the loud part still comes out near the ceiling.
        assert!(out[20_000 * 2..21_000 * 2].iter().any(|s| s.abs() > CEILING * 0.7));
    }

    #[test]
    fn it_lets_go_after_the_peaks() {
        let mut l = limiter(true);
        run(&mut l, 4_800, |i| sine(i, 2.0));
        // A second of quiet music after: back to as it was.
        let out = run(&mut l, 48_000, |i| sine(i, 0.5));
        assert!((out[47_000 * 2..].iter().fold(0.0f32, |m, s| m.max(s.abs())) - 0.5).abs() < 0.01);
    }

    #[test]
    fn a_boost_covers_its_peaks_until_theyre_out() {
        let mut l = limiter(false);
        // Turned up until the click goes in (the balance back in the middle), then not.
        let out: Vec<f32> = (0..4_800)
            .flat_map(|i| {
                if i <= 1_000 {
                    l.boost();
                }
                let s = if i == 1_000 { 2.0 } else { 0.0 };
                [l.process(s, 0), l.process(s, 1)]
            })
            .collect();
        let max = out.iter().fold(0.0f32, |m, s| m.max(s.abs()));
        assert!(max <= CEILING * 1.01, "peak {max}");
    }

    #[test]
    fn quiet_audio_is_bit_exact_after_the_fixed_lookahead() {
        let mut l = limiter(false);
        let out = run(&mut l, 4_800, |i| sine(i, 0.5));
        assert_eq!(out[1_000 * 2], sine(1_000 - 96, 0.5));
    }

    #[test]
    fn four_phase_true_peak_catches_the_quarter_rate_tone() {
        let mut l = limiter(false);
        let out = run(&mut l, 4_800, |i| match i % 4 { 0 | 1 => 0.95, _ => -0.95 });
        let steady = &out[1_000 * 2..4_000 * 2];
        let sample_peak = steady.iter().fold(0.0f32, |m, s| m.max(s.abs()));
        assert!(sample_peak < 0.75, "sample peak after limiting: {sample_peak:.3}");
        let gain = sample_peak / 0.95;
        let estimated_true_peak = 1.343 * gain;
        assert!(estimated_true_peak <= CEILING * 1.01, "true peak {estimated_true_peak:.3}, gain {:.3}", l.gain);
    }
}
