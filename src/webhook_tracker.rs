//! Optional playback updates for a self-hosted tracker.

use std::{
    collections::VecDeque,
    path::Path,
    sync::mpsc::{self, Receiver, Sender},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};

const DEFAULT_ENDPOINT: &str = "https://twil3akine.org/api/ytm/ingest";
const HEARTBEAT: Duration = Duration::from_secs(60);
const SEEK_THRESHOLD: Duration = Duration::from_secs(5);
const SHUTDOWN_WAIT: Duration = Duration::from_secs(4);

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
    Shutdown(Sender<()>),
}

#[derive(Clone, Copy)]
struct RetryPolicy {
    connect_timeout: Duration,
    request_timeout: Duration,
    stopped_timeout: Duration,
    backoffs: [Duration; 2],
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(10),
            stopped_timeout: Duration::from_secs(3),
            backoffs: [Duration::from_millis(500), Duration::from_millis(1500)],
        }
    }
}

pub struct Tracker {
    tx: Option<Sender<Command>>,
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
            let (tx, rx) = mpsc::channel();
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
            let _ = tx.send(Command::Send(sanitize(payload)));
        }
    }

    pub fn shutdown(&mut self) {
        if let Some(current) = self.state.current.take() {
            self.send(with_event(current, Event::Stopped, self.state.last_pos));
        }
        if let Some(tx) = self.tx.take() {
            let (done_tx, done_rx) = mpsc::channel();
            let _ = tx.send(Command::Shutdown(done_tx));
            if done_rx.recv_timeout(SHUTDOWN_WAIT).is_ok() {
                if let Some(worker) = self.worker.take() {
                    let _ = worker.join();
                }
            } else {
                log::warn!("tracker shutdown timed out before delivery completed");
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

fn sanitize(mut payload: Payload) -> Payload {
    payload.artists.retain(|artist| !artist.trim().is_empty());
    payload
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeliveryError {
    Retryable,
    Permanent,
}

async fn post(
    client: &reqwest::Client,
    config: &Config,
    payload: &Payload,
    policy: RetryPolicy,
) -> Result<(), DeliveryError> {
    let timeout = if payload.event == Event::Stopped {
        policy.stopped_timeout
    } else {
        policy.request_timeout
    };
    let result = client
        .post(&config.endpoint)
        .timeout(timeout)
        .bearer_auth(&config.token)
        .json(payload)
        .send()
        .await;
    match result {
        Err(error) => {
            log::warn!("tracker {:?} transport error: {error}", payload.event);
            Err(DeliveryError::Retryable)
        }
        Ok(response) if response.status().is_success() => Ok(()),
        Ok(response) => {
            let status = response.status();
            log::warn!("tracker {:?} HTTP response: {status}", payload.event);
            if status == reqwest::StatusCode::REQUEST_TIMEOUT
                || status == reqwest::StatusCode::TOO_MANY_REQUESTS
                || status.is_server_error()
            {
                Err(DeliveryError::Retryable)
            } else {
                Err(DeliveryError::Permanent)
            }
        }
    }
}

fn is_state_update(payload: &Payload) -> bool {
    matches!(
        payload.event,
        Event::NowPlaying | Event::Paused | Event::Stopped
    )
}

fn enqueue_payload(queue: &mut VecDeque<Command>, payload: Payload) {
    let payload = sanitize(payload);
    if is_state_update(&payload) {
        queue.retain(|command| !matches!(command, Command::Send(old) if is_state_update(old)));
    }
    queue.push_back(Command::Send(payload));
}

fn enqueue_command(queue: &mut VecDeque<Command>, command: Command) {
    match command {
        Command::Send(payload) => enqueue_payload(queue, payload),
        shutdown @ Command::Shutdown(_) => queue.push_back(shutdown),
    }
}

fn drain_commands(rx: &Receiver<Command>, queue: &mut VecDeque<Command>) {
    while let Ok(command) = rx.try_recv() {
        enqueue_command(queue, command);
    }
}

fn deliver(
    rx: &Receiver<Command>,
    queue: &mut VecDeque<Command>,
    runtime: &tokio::runtime::Runtime,
    client: &reqwest::Client,
    config: &Config,
    policy: RetryPolicy,
    payload: Payload,
) {
    for attempt in 0..=policy.backoffs.len() {
        match runtime.block_on(post(client, config, &payload, policy)) {
            Ok(()) | Err(DeliveryError::Permanent) => return,
            Err(DeliveryError::Retryable) if attempt == policy.backoffs.len() => return,
            Err(DeliveryError::Retryable) => {}
        }

        match rx.recv_timeout(policy.backoffs[attempt]) {
            Ok(command) => {
                enqueue_payload(queue, payload);
                enqueue_command(queue, command);
                drain_commands(rx, queue);
                return;
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
        }
    }
}

fn send_loop(rx: Receiver<Command>, config: Config) {
    send_loop_with_policy(rx, config, RetryPolicy::default());
}

fn send_loop_with_policy(rx: Receiver<Command>, config: Config, policy: RetryPolicy) {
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
    let client = match reqwest::Client::builder()
        .timeout(policy.request_timeout)
        .connect_timeout(policy.connect_timeout)
        .build()
    {
        Ok(client) => client,
        Err(e) => {
            log::warn!("tracker HTTP client: {e}");
            return;
        }
    };
    let mut queue = VecDeque::new();
    loop {
        let command = match queue.pop_front() {
            Some(command) => command,
            None => match rx.recv() {
                Ok(command) => command,
                Err(_) => break,
            },
        };
        match command {
            Command::Send(payload) => {
                let mut batch = VecDeque::new();
                enqueue_payload(&mut batch, payload);
                while let Some(command) = queue.pop_front() {
                    enqueue_command(&mut batch, command);
                }
                drain_commands(&rx, &mut batch);
                let next = batch.pop_front();
                queue = batch;
                if let Some(Command::Send(payload)) = next {
                    deliver(&rx, &mut queue, &runtime, &client, &config, policy, payload);
                } else if let Some(Command::Shutdown(done)) = next {
                    let _ = done.send(());
                    break;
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
        let (tx, rx) = mpsc::channel();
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
        std::fs::write(
            &path,
            r#"{"endpoint":"http://localhost/ingest","token":"file-token"}"#,
        )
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

    fn fast_policy() -> RetryPolicy {
        RetryPolicy {
            connect_timeout: Duration::from_millis(300),
            request_timeout: Duration::from_millis(500),
            stopped_timeout: Duration::from_millis(500),
            backoffs: [Duration::ZERO, Duration::ZERO],
        }
    }

    fn local_config(listener: &TcpListener) -> Config {
        Config {
            endpoint: format!("http://{}/ingest", listener.local_addr().unwrap()),
            token: "test-token".into(),
        }
    }

    fn respond(stream: &mut std::net::TcpStream, status: u16) {
        let reason = match status {
            200 => "OK",
            400 => "Bad Request",
            401 => "Unauthorized",
            429 => "Too Many Requests",
            500 => "Internal Server Error",
            _ => "Service Unavailable",
        };
        write!(
            stream,
            "HTTP/1.1 {status} {reason}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
    }

    fn read_request(stream: &mut std::net::TcpStream) -> String {
        let mut request = Vec::new();
        let mut buffer = [0; 1024];
        let mut body_end = None;
        loop {
            let count = stream.read(&mut buffer).unwrap();
            if count == 0 {
                break;
            }
            request.extend_from_slice(&buffer[..count]);
            if body_end.is_none()
                && let Some(headers_end) =
                    request.windows(4).position(|window| window == b"\r\n\r\n")
            {
                let headers = String::from_utf8_lossy(&request[..headers_end]);
                let body_len = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                body_end = Some(headers_end + 4 + body_len);
            }
            if body_end.is_some_and(|end| request.len() >= end) {
                break;
            }
        }
        String::from_utf8_lossy(&request).into_owned()
    }

    fn run_delivery_statuses(statuses: Vec<u16>) -> usize {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = local_config(&listener).endpoint;
        let (count_tx, count_rx) = mpsc::channel();
        let (first_tx, first_rx) = mpsc::channel();
        let server = thread::spawn(move || {
            let mut count = 0;
            for status in statuses {
                let (mut stream, _) = listener.accept().unwrap();
                count += 1;
                let _ = read_request(&mut stream);
                respond(&mut stream, status);
                if count == 1 {
                    let _ = first_tx.send(());
                }
            }
            listener.set_nonblocking(true).unwrap();
            let until = Instant::now() + Duration::from_millis(100);
            while Instant::now() < until {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        count += 1;
                        let _ = read_request(&mut stream);
                        respond(&mut stream, 200);
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2))
                    }
                    Err(error) => panic!("accept failed: {error}"),
                }
            }
            count_tx.send(count).unwrap();
        });
        let (tx, rx) = mpsc::channel();
        tx.send(Command::Send(payload("test", 180_000))).unwrap();
        let worker = thread::spawn(move || {
            send_loop_with_policy(
                rx,
                Config {
                    endpoint,
                    token: "test-token".into(),
                },
                fast_policy(),
            )
        });
        first_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        tx.send(Command::Shutdown(done_tx)).unwrap();
        done_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        worker.join().unwrap();
        let count = count_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        server.join().unwrap();
        count
    }

    #[test]
    fn retryable_server_error_is_retried_until_success() {
        for transient_status in [503, 500, 429] {
            assert_eq!(run_delivery_statuses(vec![transient_status, 200]), 2);
        }
    }

    #[test]
    fn non_retryable_client_errors_are_not_retried() {
        assert_eq!(run_delivery_statuses(vec![401]), 1);
        assert_eq!(run_delivery_statuses(vec![400]), 1);
    }

    #[test]
    fn queue_keeps_scrobbles_and_supersedes_stale_state_updates() {
        let mut queue = VecDeque::new();
        enqueue_payload(&mut queue, payload("old", 180_000));
        enqueue_payload(
            &mut queue,
            with_event(
                payload("scrobble", 180_000),
                Event::Scrobble,
                Duration::from_secs(90),
            ),
        );
        enqueue_payload(
            &mut queue,
            with_event(
                payload("latest", 180_000),
                Event::Paused,
                Duration::from_secs(42),
            ),
        );
        let queued: Vec<_> = queue
            .into_iter()
            .filter_map(|command| match command {
                Command::Send(payload) => Some((payload.event, payload.video_id)),
                Command::Shutdown(_) => None,
            })
            .collect();
        assert_eq!(
            queued,
            [
                (Event::Scrobble, "scrobble".into()),
                (Event::Paused, "latest".into())
            ]
        );
    }

    #[test]
    fn shutdown_interrupts_retry_backoff_and_delivers_stopped() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = local_config(&listener).endpoint;
        let (first_seen_tx, first_seen_rx) = mpsc::channel();
        let (events_tx, events_rx) = mpsc::channel();
        let server = thread::spawn(move || {
            for (index, status) in [503, 200, 200].into_iter().enumerate() {
                let (mut stream, _) = listener.accept().unwrap();
                let request = read_request(&mut stream);
                assert!(
                    request
                        .to_ascii_lowercase()
                        .contains("authorization: bearer test-token")
                );
                let event = if request.contains("\"event\":\"now_playing\"") {
                    "now_playing"
                } else if request.contains("\"event\":\"scrobble\"") {
                    "scrobble"
                } else if request.contains("\"event\":\"stopped\"") {
                    "stopped"
                } else {
                    panic!("unexpected request body: {request}");
                };
                events_tx.send(event).unwrap();
                if index == 0 {
                    let _ = first_seen_tx.send(());
                }
                respond(&mut stream, status);
            }
        });
        let (tx, rx) = mpsc::channel();
        tx.send(Command::Send(payload("old", 180_000))).unwrap();
        let mut policy = fast_policy();
        policy.backoffs = [Duration::from_secs(5), Duration::from_secs(5)];
        let worker = thread::spawn(move || {
            send_loop_with_policy(
                rx,
                Config {
                    endpoint,
                    token: "test-token".into(),
                },
                policy,
            )
        });
        first_seen_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        let started = Instant::now();
        tx.send(Command::Send(with_event(
            payload("old", 180_000),
            Event::Scrobble,
            Duration::from_secs(90),
        )))
        .unwrap();
        tx.send(Command::Send(with_event(
            payload("latest", 180_000),
            Event::Stopped,
            Duration::from_secs(42),
        )))
        .unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        tx.send(Command::Shutdown(done_tx)).unwrap();
        done_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
        worker.join().unwrap();
        server.join().unwrap();
        assert_eq!(
            events_rx.try_iter().collect::<Vec<_>>(),
            ["now_playing", "scrobble", "stopped"]
        );
    }

    #[test]
    fn blank_artist_names_are_removed_before_posting() {
        let mut p = payload("artist", 180_000);
        p.artists = vec![" Artist ".into(), "  ".into(), "".into()];
        assert_eq!(sanitize(p).artists, [" Artist "]);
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
