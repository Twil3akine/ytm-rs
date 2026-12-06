//! Optional playback updates for a self-hosted tracker.

use std::{
    path::Path,
    sync::mpsc::{self, Receiver, SyncSender},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};

const DEFAULT_ENDPOINT: &str = "https://twil3akine.org/api/ytm/ingest";
const HEARTBEAT: Duration = Duration::from_secs(60);
const SEEK_THRESHOLD: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Config {
    pub endpoint: String,
    pub token: String,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Event {
    NowPlaying,
    Paused,
    Stopped,
    Scrobble,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Payload {
    pub event: Event,
    pub video_id: String,
    pub title: String,
    pub artists: Vec<String>,
    pub album: Option<String>,
    pub image_url: Option<String>,
    pub youtube_url: String,
    pub progress_ms: u64,
    pub duration_ms: u64,
}

enum Command {
    Send(Payload),
    Shutdown(mpsc::Sender<()>),
}

pub struct Tracker {
    tx: Option<SyncSender<Command>>,
    worker: Option<JoinHandle<()>>,
    state: State,
}

#[derive(Default)]
struct State {
    current: Option<Payload>,
    playing: bool,
    last_pos: Duration,
    last_tick: Option<Instant>,
    last_sent: Option<Instant>,
    scrobbled: bool,
}

impl Config {
    pub fn load(data_dir: &Path) -> Option<Self> {
        let file = read_config_file(&data_dir.join("tracker.json"));
        Self::from_sources(file, |key| std::env::var(key).ok())
    }

    fn from_sources(
        file: Option<Self>,
        mut env: impl FnMut(&str) -> Option<String>,
    ) -> Option<Self> {
        let endpoint = env("YTM_TRACKER_ENDPOINT")
            .filter(|value| !value.trim().is_empty())
            .or_else(|| env("YTM_INGEST_ENDPOINT").filter(|value| !value.trim().is_empty()))
            .or_else(|| file.as_ref().map(|f| f.endpoint.clone()))
            .unwrap_or_else(|| DEFAULT_ENDPOINT.to_owned());
        let token = env("YTM_TRACKER_TOKEN")
            .filter(|value| !value.trim().is_empty())
            .or_else(|| env("YTM_INGEST_TOKEN").filter(|value| !value.trim().is_empty()))
            .or_else(|| file.map(|f| f.token))
            .unwrap_or_default();
        (!token.trim().is_empty()).then_some(Self { endpoint, token })
    }
}

fn read_config_file(path: &Path) -> Option<Config> {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str::<Config>(&s).ok())
}

impl Tracker {
    pub fn new(data_dir: &Path) -> Self {
        let config = Config::load(data_dir);
        let (tx, worker) = if config.is_some() {
            let (tx, rx) = mpsc::sync_channel(64);
            let worker_config = config.clone().expect("enabled config");
            (
                Some(tx),
                Some(
                    thread::Builder::new()
                        .name("webhook-tracker".into())
                        .spawn(move || send_loop(rx, worker_config))
                        .expect("spawn tracker worker"),
                ),
            )
        } else {
            (None, None)
        };
        Self {
            tx,
            worker,
            state: State::default(),
        }
    }

    pub fn observe(&mut self, track: Option<Payload>, playing: bool, pos: Duration, now: Instant) {
        if self.tx.is_none() {
            return;
        }
        if track.as_ref().map(|p| p.video_id.as_str())
            != self.state.current.as_ref().map(|p| p.video_id.as_str())
        {
            if let Some(prev) = self.state.current.take()
                && track.is_none()
            {
                self.send(with_event(prev, Event::Stopped, self.state.last_pos));
            }
            self.state = State {
                current: track,
                ..State::default()
            };
            self.state.last_pos = pos;
            self.state.last_tick = Some(now);
            self.state.playing = playing;
            if playing {
                self.start(now, pos);
            }
            return;
        }
        let Some(current) = self.state.current.clone() else {
            return;
        };
        if self.state.playing && !playing {
            self.send(with_event(current, Event::Paused, pos));
            self.state.playing = false;
            self.state.last_pos = pos;
            self.state.last_tick = Some(now);
            return;
        }
        if !self.state.playing && playing {
            self.state.playing = true;
            self.start(now, pos);
            return;
        }
        if !playing {
            return;
        }
        let tick = self.state.last_tick.unwrap_or(now);
        let expected = now.saturating_duration_since(tick);
        let movement = pos.abs_diff(self.state.last_pos);
        let seek = movement.abs_diff(expected) >= SEEK_THRESHOLD;
        if seek {
            self.send(with_event(current.clone(), Event::NowPlaying, pos));
            self.state.last_sent = Some(now);
        }
        if !self.state.scrobbled && scrobble_due(current.duration_ms, pos) {
            self.send(with_event(current.clone(), Event::Scrobble, pos));
            self.state.scrobbled = true;
        }
        if self
            .state
            .last_sent
            .is_none_or(|sent| now.saturating_duration_since(sent) >= HEARTBEAT)
        {
            self.send(with_event(current, Event::NowPlaying, pos));
            self.state.last_sent = Some(now);
        }
        self.state.last_pos = pos;
        self.state.last_tick = Some(now);
    }

    fn start(&mut self, now: Instant, pos: Duration) {
        if let Some(current) = self.state.current.clone() {
            self.send(with_event(current.clone(), Event::NowPlaying, pos));
            self.state.scrobbled = scrobble_due(current.duration_ms, pos);
            self.state.last_sent = Some(now);
            self.state.last_tick = Some(now);
            self.state.last_pos = pos;
        }
    }

    fn send(&self, payload: Payload) {
        if let Some(tx) = &self.tx {
            let _ = tx.try_send(Command::Send(payload));
        }
    }

    pub fn shutdown(&mut self) {
        if let Some(current) = self.state.current.take() {
            self.send(with_event(current, Event::Stopped, self.state.last_pos));
        }
        if let Some(tx) = self.tx.take() {
            let (done_tx, done_rx) = mpsc::channel();
            let _ = tx.try_send(Command::Shutdown(done_tx));
            if done_rx.recv_timeout(Duration::from_millis(1500)).is_ok()
                && let Some(worker) = self.worker.take()
            {
                let _ = worker.join();
            }
        }
    }
}

impl Drop for Tracker {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn with_event(mut payload: Payload, event: Event, pos: Duration) -> Payload {
    payload.event = event;
    payload.progress_ms = pos.as_millis().min(u64::MAX as u128) as u64;
    payload
}

fn scrobble_due(duration_ms: u64, pos: Duration) -> bool {
    let duration = Duration::from_millis(duration_ms);
    duration >= Duration::from_secs(30) && pos >= (duration / 2).min(Duration::from_secs(240))
}

fn send_loop(rx: Receiver<Command>, config: Config) {
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            log::warn!("tracker runtime: {e}");
            return;
        }
    };
    let client = match runtime.block_on(async {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(3))
            .connect_timeout(Duration::from_secs(2))
            .build()
    }) {
        Ok(client) => client,
        Err(e) => {
            log::warn!("tracker HTTP client: {e}");
            return;
        }
    };
    while let Ok(command) = rx.recv() {
        match command {
            Command::Send(payload) => {
                let result = runtime.block_on(async {
                    client
                        .post(&config.endpoint)
                        .bearer_auth(&config.token)
                        .json(&payload)
                        .send()
                        .await
                });
                if let Err(e) = result {
                    log::debug!("tracker update failed: {e}");
                }
            }
            Command::Shutdown(done) => {
                let _ = done.send(());
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        net::TcpListener,
    };

    fn payload(id: &str, duration_ms: u64) -> Payload {
        Payload {
            event: Event::NowPlaying,
            video_id: id.into(),
            title: "Title".into(),
            artists: vec!["Artist".into()],
            album: Some("Album".into()),
            image_url: Some("https://img.test/544.jpg".into()),
            youtube_url: format!("https://music.youtube.com/watch?v={id}"),
            progress_ms: 0,
            duration_ms,
        }
    }

    fn test_tracker() -> (Tracker, Receiver<Command>) {
        let (tx, rx) = mpsc::sync_channel(128);
        (
            Tracker {
                tx: Some(tx),
                worker: None,
                state: State::default(),
            },
            rx,
        )
    }

    fn events(rx: &Receiver<Command>) -> Vec<Payload> {
        let mut result = Vec::new();
        while let Ok(Command::Send(p)) = rx.try_recv() {
            result.push(p);
        }
        result
    }

    #[test]
    fn config_environment_overrides_file_and_empty_token_disables() {
        let file = Some(Config {
            endpoint: "file-endpoint".into(),
            token: "file-token".into(),
        });
        let config = Config::from_sources(file, |key| match key {
            "YTM_TRACKER_ENDPOINT" => Some("env-endpoint".into()),
            "YTM_TRACKER_TOKEN" => Some("env-token".into()),
            _ => None,
        })
        .unwrap();
        assert_eq!(config.endpoint, "env-endpoint");
        assert_eq!(config.token, "env-token");
        let config = Config::from_sources(
            Some(Config {
                endpoint: "file-endpoint".into(),
                token: "file-token".into(),
            }),
            |key| match key {
                "YTM_INGEST_ENDPOINT" => Some("fallback-endpoint".into()),
                _ => None,
            },
        )
        .unwrap();
        assert_eq!(config.endpoint, "fallback-endpoint");
        assert_eq!(config.token, "file-token");
        let config = Config::from_sources(None, |key| match key {
            "YTM_TRACKER_TOKEN" => Some(String::new()),
            "YTM_INGEST_TOKEN" => Some("ingest-token".into()),
            _ => None,
        })
        .unwrap();
        assert_eq!(config.token, "ingest-token");
        assert!(Config::from_sources(None, |_| None).is_none());
        assert!(
            Config::from_sources(
                Some(Config {
                    endpoint: DEFAULT_ENDPOINT.into(),
                    token: "   ".into()
                }),
                |_| None
            )
            .is_none()
        );
    }

    #[test]
    fn reads_tracker_json_from_data_directory() {
        let dir = std::env::temp_dir().join(format!(
            "ytm-rs-tracker-test-{}-{}",
            std::process::id(),
            Instant::now().elapsed().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("tracker.json");
        std::fs::write(&path, r#"{"endpoint":"http://localhost/ingest","token":"file-token"}"#)
            .unwrap();
        let config = read_config_file(&path).unwrap();
        assert_eq!(config.endpoint, "http://localhost/ingest");
        assert_eq!(config.token, "file-token");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn playback_transitions_and_heartbeat() {
        let (mut tracker, rx) = test_tracker();
        let t = Instant::now();
        tracker.observe(Some(payload("one", 600_000)), true, Duration::ZERO, t);
        assert_eq!(
            events(&rx)
                .iter()
                .map(|p| p.event.clone())
                .collect::<Vec<_>>(),
            [Event::NowPlaying]
        );
        tracker.observe(
            Some(payload("one", 600_000)),
            true,
            Duration::from_secs(1),
            t + Duration::from_secs(1),
        );
        assert!(events(&rx).is_empty());
        tracker.observe(
            Some(payload("one", 120_000)),
            true,
            Duration::from_secs(62),
            t + Duration::from_secs(61),
        );
        assert_eq!(
            events(&rx)
                .iter()
                .map(|p| p.event.clone())
                .collect::<Vec<_>>(),
            [Event::NowPlaying]
        );
        tracker.observe(
            Some(payload("two", 120_000)),
            true,
            Duration::ZERO,
            t + Duration::from_secs(62),
        );
        assert_eq!(
            events(&rx)
                .iter()
                .map(|p| p.video_id.as_str())
                .collect::<Vec<_>>(),
            ["two"]
        );
        tracker.observe(
            Some(payload("two", 120_000)),
            false,
            Duration::from_secs(1),
            t + Duration::from_secs(63),
        );
        assert_eq!(
            events(&rx)
                .iter()
                .map(|p| p.event.clone())
                .collect::<Vec<_>>(),
            [Event::Paused]
        );
        tracker.observe(
            Some(payload("two", 120_000)),
            true,
            Duration::from_secs(1),
            t + Duration::from_secs(65),
        );
        assert_eq!(
            events(&rx)
                .iter()
                .map(|p| p.event.clone())
                .collect::<Vec<_>>(),
            [Event::NowPlaying]
        );
        tracker.observe(
            Some(payload("two", 120_000)),
            true,
            Duration::from_secs(7),
            t + Duration::from_secs(66),
        );
        assert_eq!(
            events(&rx)
                .iter()
                .map(|p| p.event.clone())
                .collect::<Vec<_>>(),
            [Event::NowPlaying]
        );
        tracker.observe(
            Some(payload("two", 120_000)),
            true,
            Duration::from_secs(9),
            t + Duration::from_secs(67),
        );
        assert!(events(&rx).is_empty());
        tracker.observe(None, false, Duration::ZERO, t + Duration::from_secs(68));
        assert_eq!(
            events(&rx)
                .iter()
                .map(|p| p.event.clone())
                .collect::<Vec<_>>(),
            [Event::Stopped]
        );
    }

    #[test]
    fn scrobble_thresholds_match_existing_services() {
        assert!(!scrobble_due(29_999, Duration::from_secs(29)));
        assert!(!scrobble_due(120_000, Duration::from_secs(59)));
        assert!(scrobble_due(120_000, Duration::from_secs(60)));
        assert!(!scrobble_due(600_000, Duration::from_secs(239)));
        assert!(scrobble_due(600_000, Duration::from_secs(240)));
        let (mut tracker, rx) = test_tracker();
        let now = Instant::now();
        tracker.observe(Some(payload("short", 29_000)), true, Duration::ZERO, now);
        tracker.observe(
            Some(payload("short", 29_000)),
            true,
            Duration::from_secs(29),
            now + Duration::from_secs(29),
        );
        assert!(events(&rx).iter().all(|p| p.event != Event::Scrobble));
    }

    #[test]
    fn scrobbles_once_at_half_or_four_minutes() {
        let (mut tracker, rx) = test_tracker();
        let now = Instant::now();
        tracker.observe(Some(payload("normal", 120_000)), true, Duration::ZERO, now);
        events(&rx);
        tracker.observe(
            Some(payload("normal", 120_000)),
            true,
            Duration::from_secs(60),
            now + Duration::from_secs(60),
        );
        assert_eq!(
            events(&rx)
                .iter()
                .filter(|p| p.event == Event::Scrobble)
                .count(),
            1
        );
        tracker.observe(
            Some(payload("normal", 120_000)),
            true,
            Duration::from_secs(61),
            now + Duration::from_secs(61),
        );
        assert_eq!(
            events(&rx)
                .iter()
                .filter(|p| p.event == Event::Scrobble)
                .count(),
            0
        );

        tracker.observe(
            Some(payload("long", 600_000)),
            true,
            Duration::ZERO,
            now + Duration::from_secs(62),
        );
        events(&rx);
        tracker.observe(
            Some(payload("long", 600_000)),
            true,
            Duration::from_secs(240),
            now + Duration::from_secs(302),
        );
        assert_eq!(
            events(&rx)
                .iter()
                .filter(|p| p.event == Event::Scrobble)
                .count(),
            1
        );
    }

    #[test]
    fn payload_uses_server_field_names() {
        let json = serde_json::to_value(payload("abc", 210_000)).unwrap();
        assert_eq!(json["imageUrl"], "https://img.test/544.jpg");
        assert_eq!(json["youtubeUrl"], "https://music.youtube.com/watch?v=abc");
        assert_eq!(json["event"], "now_playing");
        assert_eq!(json["progressMs"], 0);
    }

    #[test]
    fn posts_bearer_authorization_to_local_listener() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}/ingest", listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut buf = [0; 1024];
            loop {
                let n = stream.read(&mut buf).unwrap();
                if n == 0 {
                    break;
                }
                request.extend_from_slice(&buf[..n]);
                if request.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let text = String::from_utf8_lossy(&request).to_ascii_lowercase();
            assert!(text.contains("authorization: bearer secret-token"));
            assert!(text.contains("content-type: application/json"));
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .unwrap();
        });
        let (tx, rx) = mpsc::sync_channel(2);
        tx.send(Command::Send(payload("abc", 210_000))).unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        tx.send(Command::Shutdown(done_tx)).unwrap();
        drop(tx);
        send_loop(
            rx,
            Config {
                endpoint,
                token: "secret-token".into(),
            },
        );
        done_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        server.join().unwrap();
    }
}
