#![allow(dead_code)]

use {
    atc_protocol::{
        ClientControl, ClientFrame, DaemonEvent, FrameDecoder, MachineName, PROTOCOL_VERSION,
        RequestId, RequestOp, ResponseBody, RpcError, SeqNo, ServerControl, ServerFrame, TabId,
    },
    atcd::{
        paths::AtcdPaths,
        serve::{BoundDaemonEndpoints, DaemonServer, DaemonShutdownHandle, ServeOptions},
    },
    core::time::Duration,
    std::{
        collections::BTreeMap,
        fs,
        io::{ErrorKind, Read, Write},
        net::{Shutdown, SocketAddr, TcpStream},
        os::unix::net::UnixStream,
        path::{Path, PathBuf},
        sync::atomic::{AtomicU64, Ordering},
        thread::{self, JoinHandle},
        time::Instant,
    },
};

static NEXT_TEST_ROOT_ID: AtomicU64 = AtomicU64::new(1);

/// Short `/tmp`-rooted directory tree keeping Unix socket `sun_path` well within macOS XNU's
/// `104`-byte limit and cleaning up automatically on drop.
pub struct TempTestRoot {
    pub root: PathBuf,
    pub paths: AtcdPaths,
}

impl TempTestRoot {
    pub fn new(tag: &str) -> Self {
        let seq = NEXT_TEST_ROOT_ID.fetch_add(1, Ordering::Relaxed);
        let root = PathBuf::from(format!("/tmp/atc-{tag}-{}-{seq}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let home_dir = root.join("home");
        let config_dir = root.join("cfg").join("atc");
        let state_dir = root.join("st").join("atc");
        fs::create_dir_all(&home_dir).expect("create test home_dir");
        let paths = AtcdPaths::from_roots(home_dir, config_dir, state_dir);
        Self { root, paths }
    }
}

impl Drop for TempTestRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Returns the compiled `atcd` binary path injected by Cargo for integration tests.
pub fn atcd_bin_path() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_atcd"))
}

/// In-process running [`DaemonServer`] on a dedicated thread with clean shutdown join on drop.
pub struct RunningDaemon {
    pub endpoints: BoundDaemonEndpoints,
    shutdown: DaemonShutdownHandle,
    join_handle: Option<JoinHandle<Result<(), atcd::error::DaemonError>>>,
}

impl RunningDaemon {
    pub fn start(options: ServeOptions) -> Result<Self, atcd::error::DaemonError> {
        let (mut server, endpoints, shutdown) = DaemonServer::bind_and_initialize(options)?;
        let join_handle = thread::Builder::new()
            .name("test-atcd-serve".to_owned())
            .spawn(move || server.run())
            .expect("spawn test DaemonServer thread");
        Ok(Self {
            endpoints,
            shutdown,
            join_handle: Some(join_handle),
        })
    }

    pub fn stop(&mut self) {
        self.shutdown.request_shutdown();
        if let Some(handle) = self.join_handle.take() {
            let res = handle.join().expect("DaemonServer thread panicked");
            res.expect("DaemonServer::run returned an error");
        }
    }
}

impl Drop for RunningDaemon {
    fn drop(&mut self) {
        self.shutdown.request_shutdown();
        if let Some(handle) = self.join_handle.take() {
            let _ = handle.join();
        }
    }
}

enum ClientWireStream {
    Unix(UnixStream),
    Tcp(TcpStream),
}

impl ClientWireStream {
    fn set_read_timeout(&self, timeout: Option<Duration>) {
        match self {
            Self::Unix(s) => s.set_read_timeout(timeout).expect("set Unix read timeout"),
            Self::Tcp(s) => s.set_read_timeout(timeout).expect("set Tcp read timeout"),
        }
    }

    fn shutdown_write(&self) {
        match self {
            Self::Unix(s) => s.shutdown(Shutdown::Write).expect("Unix shutdown write"),
            Self::Tcp(s) => s.shutdown(Shutdown::Write).expect("Tcp shutdown write"),
        }
    }

    fn read_bytes(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Unix(s) => s.read(buf),
            Self::Tcp(s) => s.read(buf),
        }
    }

    fn write_all_bytes(&mut self, buf: &[u8]) -> std::io::Result<()> {
        match self {
            Self::Unix(s) => s.write_all(buf),
            Self::Tcp(s) => s.write_all(buf),
        }
    }
}

/// Synchronous wire test client speaking `atc-protocol` (`0x01`–`0x04`) over Unix or TCP sockets
/// and asserting strictly contiguous `0x02` `stream_offset`s per attached `TabId`.
pub struct TestClient {
    stream: ClientWireStream,
    decoder: FrameDecoder,
    next_request_id: u64,
    auto_ack: bool,
    pub events: Vec<(SeqNo, DaemonEvent)>,
    pub terminal_bytes: BTreeMap<TabId, Vec<u8>>,
    pub expected_next_offset: BTreeMap<TabId, u64>,
    pub first_offset: BTreeMap<TabId, u64>,
}

impl TestClient {
    pub fn connect_unix(socket_path: &Path) -> Self {
        let stream = UnixStream::connect(socket_path).expect("connect to atcd.sock");
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .expect("set read timeout");
        stream
            .set_write_timeout(Some(Duration::from_secs(10)))
            .expect("set write timeout");
        Self::from_stream(ClientWireStream::Unix(stream))
    }

    pub fn connect_tcp(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).expect("connect to atcd TCP listener");
        stream.set_nodelay(true).expect("set TCP_NODELAY");
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .expect("set read timeout");
        stream
            .set_write_timeout(Some(Duration::from_secs(10)))
            .expect("set write timeout");
        Self::from_stream(ClientWireStream::Tcp(stream))
    }

    fn from_stream(stream: ClientWireStream) -> Self {
        Self {
            stream,
            decoder: FrameDecoder::new(),
            next_request_id: 1,
            auto_ack: true,
            events: Vec::new(),
            terminal_bytes: BTreeMap::new(),
            expected_next_offset: BTreeMap::new(),
            first_offset: BTreeMap::new(),
        }
    }

    pub fn set_auto_ack(&mut self, enabled: bool) {
        self.auto_ack = enabled;
    }

    pub fn shutdown_write(&self) {
        self.stream.shutdown_write();
    }

    pub fn send_raw_bytes(&mut self, bytes: &[u8]) {
        self.stream
            .write_all_bytes(bytes)
            .expect("write raw wire bytes");
    }

    pub fn send_frame(&mut self, frame: &ClientFrame) {
        let wire = frame.encode_to_vec().expect("encode ClientFrame");
        self.send_raw_bytes(&wire);
    }

    pub fn handshake(&mut self) -> (MachineName, String) {
        self.send_frame(&ClientFrame::Control(ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: None,
        }));
        match self.read_next_server_frame() {
            Some(ServerFrame::Control(ServerControl::Hello {
                protocol_version,
                machine_name,
                boot_id,
            })) => {
                assert_eq!(protocol_version, PROTOCOL_VERSION);
                (machine_name, boot_id)
            },
            other => panic!("expected ServerControl::Hello, received {other:?}"),
        }
    }

    pub fn send_request_async(&mut self, op: RequestOp) -> RequestId {
        let id = RequestId::new(self.next_request_id);
        self.next_request_id += 1;
        self.send_frame(&ClientFrame::Control(ClientControl::Request { id, op }));
        id
    }

    pub fn wait_response(&mut self, target_id: RequestId) -> Result<ResponseBody, RpcError> {
        let mut out_of_order: Vec<(RequestId, Result<ResponseBody, RpcError>)> = Vec::new();
        let found = loop {
            match self.read_next_server_frame() {
                Some(ServerFrame::Control(ServerControl::Response { id, result })) => {
                    if id == target_id {
                        break result;
                    }
                    out_of_order.push((id, result));
                },
                Some(ServerFrame::Control(ServerControl::Event { seq, event })) => {
                    self.events.push((seq, event));
                },
                Some(ServerFrame::TerminalOutput {
                    tab_id,
                    stream_offset,
                    data,
                }) => {
                    self.record_terminal_output(tab_id, stream_offset, &data);
                },
                Some(ServerFrame::Control(ServerControl::Hello { .. })) => {
                    panic!("unexpected duplicate ServerControl::Hello");
                },
                None => panic!("unexpected EOF while waiting for Response({target_id})"),
            }
        };
        assert!(
            out_of_order.is_empty(),
            "unexpected earlier uncollected responses: {out_of_order:?}"
        );
        found
    }

    pub fn request(&mut self, op: RequestOp) -> Result<ResponseBody, RpcError> {
        let id = self.send_request_async(op);
        self.wait_response(id)
    }

    pub fn send_terminal_input(&mut self, tab_id: TabId, data: &[u8]) {
        self.send_frame(&ClientFrame::TerminalInput {
            tab_id,
            data: data.to_vec(),
        });
    }

    pub fn send_terminal_ack(&mut self, tab_id: TabId, consumed_offset: u64) {
        self.send_frame(&ClientFrame::TerminalAck {
            tab_id,
            consumed_offset,
        });
    }

    pub fn expect_eof(&mut self) -> bool {
        self.read_next_server_frame().is_none()
    }

    /// Reads incoming frames until `predicate` matches an accumulated `ServerControl::Event`.
    pub fn wait_for_event<P>(&mut self, timeout: Duration, mut predicate: P) -> (SeqNo, DaemonEvent)
    where
        P: FnMut(SeqNo, &DaemonEvent) -> bool,
    {
        for (seq, evt) in &self.events {
            if predicate(*seq, evt) {
                return (*seq, evt.clone());
            }
        }
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            self.pump_once_with_timeout(Duration::from_millis(50));
            for (seq, evt) in &self.events {
                if predicate(*seq, evt) {
                    return (*seq, evt.clone());
                }
            }
        }
        panic!("timed out waiting for expected DaemonEvent");
    }

    /// Waits for `0x02` output on `tab_id` containing `<prefix><value><suffix>` and returns `<value>`.
    pub fn wait_for_marker(
        &mut self,
        tab_id: TabId,
        prefix: &str,
        suffix: &str,
        timeout: Duration,
    ) -> String {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(val) = self.extract_marker(tab_id, prefix, suffix) {
                return val;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for marker '{prefix}...{suffix}' on tab {tab_id}; collected so far: {:?}",
                String::from_utf8_lossy(
                    self.terminal_bytes.get(&tab_id).map_or(&[], Vec::as_slice)
                )
            );
            self.pump_once_with_timeout(Duration::from_millis(50));
        }
    }

    /// Pumps incoming frames for `duration` without panicking on socket read timeouts.
    pub fn drain_for(&mut self, duration: Duration) {
        let deadline = Instant::now() + duration;
        while Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                break;
            }
            if !self.pump_once_with_timeout(rem.min(Duration::from_millis(40))) {
                break;
            }
        }
    }

    fn extract_marker(&self, tab_id: TabId, prefix: &str, suffix: &str) -> Option<String> {
        let buf = self.terminal_bytes.get(&tab_id)?;
        let lossy = String::from_utf8_lossy(buf);
        let start = lossy.find(prefix)? + prefix.len();
        let rest = &lossy[start..];
        let end = rest.find(suffix)?;
        Some(rest[..end].to_owned())
    }

    fn pump_once_with_timeout(&mut self, timeout: Duration) -> bool {
        self.stream.set_read_timeout(Some(timeout));
        let mut progressed = false;
        let frame_opt = self.try_read_next_server_frame_allow_timeout(&mut progressed);
        self.stream.set_read_timeout(Some(Duration::from_secs(10)));
        if let Some(frame) = frame_opt {
            self.ingest_async_frame(frame);
            return true;
        }
        progressed
    }

    fn ingest_async_frame(&mut self, frame: ServerFrame) {
        match frame {
            ServerFrame::Control(ServerControl::Event { seq, event }) => {
                self.events.push((seq, event));
            },
            ServerFrame::TerminalOutput {
                tab_id,
                stream_offset,
                data,
            } => {
                self.record_terminal_output(tab_id, stream_offset, &data);
            },
            other => panic!("unexpected server frame during async pump: {other:?}"),
        }
    }

    fn record_terminal_output(&mut self, tab_id: TabId, stream_offset: u64, data: &[u8]) {
        self.first_offset.entry(tab_id).or_insert(stream_offset);
        let expected = self
            .expected_next_offset
            .entry(tab_id)
            .or_insert(stream_offset);
        assert_eq!(
            stream_offset, *expected,
            "non-contiguous 0x02 stream_offset on tab {tab_id}"
        );
        let next = stream_offset + (data.len() as u64);
        *expected = next;
        self.terminal_bytes
            .entry(tab_id)
            .or_default()
            .extend_from_slice(data);
        if self.auto_ack {
            self.send_terminal_ack(tab_id, next);
        }
    }

    pub fn read_next_server_frame(&mut self) -> Option<ServerFrame> {
        loop {
            if let Some(frame) = self
                .decoder
                .decode_server_frame()
                .expect("valid ServerFrame on wire")
            {
                return Some(frame);
            }
            let mut scratch = [0_u8; 16_384];
            match self.stream.read_bytes(&mut scratch) {
                Ok(0) => {
                    assert_eq!(
                        self.decoder.buffered_len(),
                        0,
                        "truncated trailing frame bytes at server EOF"
                    );
                    return None;
                },
                Ok(n) => self.decoder.extend_from_slice(&scratch[..n]),
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) => panic!("reading ServerFrame failed: {err}"),
            }
        }
    }

    fn try_read_next_server_frame_allow_timeout(
        &mut self,
        progressed: &mut bool,
    ) -> Option<ServerFrame> {
        loop {
            if let Some(frame) = self
                .decoder
                .decode_server_frame()
                .expect("valid ServerFrame on wire")
            {
                *progressed = true;
                return Some(frame);
            }
            let mut scratch = [0_u8; 16_384];
            match self.stream.read_bytes(&mut scratch) {
                Ok(0) => return None,
                Ok(n) => {
                    *progressed = true;
                    self.decoder.extend_from_slice(&scratch[..n]);
                },
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                    return None;
                },
                Err(err) => panic!("reading ServerFrame failed: {err}"),
            }
        }
    }
}

/// Computes the exact IEEE / POSIX `1003.2` `cksum` CRC-32 checksum over `data` (including length octets).
pub fn posix_cksum_crc32(data: &[u8]) -> u32 {
    fn step_byte(mut crc: u32, byte: u8) -> u32 {
        crc ^= u32::from(byte) << 24;
        for _ in 0..8 {
            if (crc & 0x8000_0000) != 0 {
                crc = (crc << 1) ^ 0x04C1_1DB7;
            } else {
                crc <<= 1;
            }
        }
        crc
    }

    let mut crc = 0_u32;
    for &b in data {
        crc = step_byte(crc, b);
    }
    let mut len = data.len();
    while len != 0 {
        crc = step_byte(crc, (len & 0xff) as u8);
        len >>= 8;
    }
    !crc
}
