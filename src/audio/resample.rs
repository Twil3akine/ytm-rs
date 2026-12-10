//! A small, fixed-cost windowed-sinc rate converter for the player sources.

use std::f64::consts::PI;
use std::time::Duration;

const TAPS: usize = 36;
const LEFT: usize = TAPS / 2 - 1;
const RING_FRAMES: usize = 256;
const PHASES: usize = 256;

pub struct Resampler<S> {
    inner: S,
    channels: usize,
    source_rate: u32,
    target_rate: u32,
    coefficients: Vec<f32>,
    position: f64,
    ring: Vec<f32>,
    loaded: u64,
    eof: bool,
    output_channel: usize,
}

impl<S: rodio::Source> Resampler<S> {
    pub fn new(inner: S, target_rate: u32) -> Self {
        let source_rate = inner.sample_rate().get();
        let channels = inner.channels().get() as usize;
        // Leave a transition band for the compact filter when downsampling. Upsampling
        // keeps the original full-band cutoff.
        let cutoff = (target_rate as f64 / source_rate as f64).min(1.0)
            * if target_rate < source_rate { 0.92 } else { 1.0 };
        let coefficients = if source_rate == target_rate { Vec::new() } else {
            (0..PHASES).flat_map(|phase| {
                let frac = phase as f64 / PHASES as f64;
                let mut weights = [0.0; TAPS];
                let mut total = 0.0;
                for (tap, weight) in weights.iter_mut().enumerate() {
                    let x = tap as isize - LEFT as isize;
                    let x = x as f64 - frac;
                    let normalized = x / (TAPS as f64 / 2.0);
                    let window = 0.42 + 0.5 * (PI * normalized).cos() + 0.08 * (2.0 * PI * normalized).cos();
                    *weight = cutoff * Self::sinc(x * cutoff) * window;
                    total += *weight;
                }
                weights.into_iter().map(move |w| (w / total) as f32)
            }).collect()
        };
        Self {
            inner,
            channels,
            source_rate,
            target_rate,
            coefficients,
            position: 0.0,
            // Each channel owns a mirrored ring: every loaded sample is stored twice,
            // so each FIR window is one contiguous slice with no wrap in its dot product.
            ring: vec![0.0; RING_FRAMES * 2 * channels],
            loaded: 0,
            eof: false,
            output_channel: 0,
        }
    }

    fn ensure(&mut self, frame: u64) {
        while !self.eof && self.loaded <= frame {
            let index = self.loaded as usize % RING_FRAMES;
            for channel in 0..self.channels {
                let Some(sample) = self.inner.next() else {
                    self.eof = true;
                    break;
                };
                let base = channel * RING_FRAMES * 2;
                self.ring[base + index] = sample;
                self.ring[base + index + RING_FRAMES] = sample;
            }
            if !self.eof {
                self.loaded += 1;
            }
        }
    }

    fn sinc(x: f64) -> f64 {
        if x.abs() < 1e-12 { 1.0 } else { (PI * x).sin() / (PI * x) }
    }
}

impl<S: rodio::Source> Iterator for Resampler<S> {
    type Item = rodio::Sample;

    fn next(&mut self) -> Option<Self::Item> {
        if self.source_rate == self.target_rate {
            return self.inner.next();
        }
        let center = self.position.floor() as i64;
        self.ensure((center + (TAPS - LEFT - 1) as i64) as u64);
        if self.eof && center as u64 >= self.loaded {
            return None;
        }
        let channel = self.output_channel;
        let phase = ((self.position.fract() * PHASES as f64).round() as usize).min(PHASES - 1);
        let first = (center - LEFT as i64).rem_euclid(RING_FRAMES as i64) as usize;
        let samples = channel * RING_FRAMES * 2 + first;
        let coefficients = phase * TAPS;
        let mut sum = 0.0f32;
        // Both slices are contiguous and fixed-size; LLVM can vectorize this dot product.
        for tap in 0..TAPS {
            sum += self.ring[samples + tap] * self.coefficients[coefficients + tap];
        }
        self.output_channel += 1;
        if self.output_channel == self.channels {
            self.output_channel = 0;
            self.position += self.source_rate as f64 / self.target_rate as f64;
        }
        Some(sum)
    }
}

impl<S: rodio::Source> rodio::Source for Resampler<S> {
    fn current_span_len(&self) -> Option<usize> {
        (self.source_rate == self.target_rate).then(|| self.inner.current_span_len()).flatten()
    }
    fn channels(&self) -> rodio::ChannelCount { self.inner.channels() }
    fn sample_rate(&self) -> rodio::SampleRate { std::num::NonZero::new(self.target_rate).unwrap() }
    fn total_duration(&self) -> Option<Duration> { self.inner.total_duration() }
    fn try_seek(&mut self, pos: Duration) -> Result<(), rodio::source::SeekError> {
        self.inner.try_seek(pos)?;
        self.position = 0.0;
        self.loaded = 0;
        self.eof = false;
        self.output_channel = 0;
        self.ring.fill(0.0);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZero;

    fn sine(rate: u32, hz: f32, count: usize) -> rodio::buffer::SamplesBuffer {
        rodio::buffer::SamplesBuffer::new(NonZero::new(1).unwrap(), NonZero::new(rate).unwrap(),
            (0..count).map(|i| (2.0 * std::f32::consts::PI * hz * i as f32 / rate as f32).sin()).collect::<Vec<_>>())
    }

    fn rms(v: &[f32]) -> f32 { (v.iter().map(|x| x * x).sum::<f32>() / v.len() as f32).sqrt() }

    #[test]
    fn equal_rates_are_an_exact_pass_through() {
        let input = vec![0.1, -0.2, 0.3, -0.4];
        let src = rodio::buffer::SamplesBuffer::new(NonZero::new(1).unwrap(), NonZero::new(48_000).unwrap(), input.clone());
        let out: Vec<_> = Resampler::new(src, 48_000).collect();
        assert_eq!(out, input);
    }

    #[test]
    fn common_rate_conversions_preserve_a_sine() {
        for (src, dst) in [(44_100, 48_000), (48_000, 44_100)] {
            let out: Vec<_> = Resampler::new(sine(src, 1000.0, src as usize), dst).collect();
            let body = &out[64..out.len() - 64];
            assert!((rms(body) - 0.707).abs() < 0.015, "{src}->{dst}: {}", rms(body));
            let error = body.iter().enumerate().map(|(i, sample)| {
                let expected = (2.0 * std::f32::consts::PI * 1000.0 * (i + 64) as f32 / dst as f32).sin();
                (sample - expected).powi(2)
            }).sum::<f32>() / body.len() as f32;
            assert!(error.sqrt() < 0.01, "{src}->{dst} RMS error: {}", error.sqrt());
        }
    }

    #[test]
    fn downsampling_rejects_tones_above_the_new_nyquist() {
        let out: Vec<_> = Resampler::new(sine(48_000, 23_000.0, 48_000), 44_100).collect();
        let body = &out[64..out.len() - 64];
        let attenuation_db = 20.0 * (rms(body) / 0.707).log10();
        eprintln!("48k->44.1k 23 kHz attenuation: {attenuation_db:.1} dB");
        assert!(attenuation_db < -35.0, "attenuation {attenuation_db:.1} dB");
    }

    #[test]
    #[ignore = "release-mode audio resampler benchmark"]
    fn benchmark_ten_seconds_of_stereo_48k_to_44k1() {
        let input: Vec<_> = (0..480_000)
            .flat_map(|i| {
                let sample = (2.0 * std::f32::consts::PI * 997.0 * i as f32 / 48_000.0).sin();
                [sample, sample]
            })
            .collect();
        let source = rodio::buffer::SamplesBuffer::new(
            NonZero::new(2).unwrap(),
            NonZero::new(48_000).unwrap(),
            input,
        );
        let start = std::time::Instant::now();
        let output: Vec<_> = Resampler::new(source, 44_100).collect();
        let elapsed = start.elapsed();
        let checksum = std::hint::black_box(output.iter().fold(0.0f32, |sum, sample| sum + sample));
        eprintln!("resampled {} samples in {elapsed:?}; checksum={checksum}", output.len());
    }
}
