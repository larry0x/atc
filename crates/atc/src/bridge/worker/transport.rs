//! Asynchronous Unix/TCP transport dialing, framed reading, and prioritized writing tasks.

use {
    crate::config::{MachineEndpoint, TcpHost},
    atc_protocol::{FrameDecoder, MachineName, ServerFrame},
    core::time::Duration,
    std::{net::SocketAddr, time::Instant},
    tokio::{
        io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
        net::{TcpStream, UnixStream},
        sync::{mpsc, watch},
    },
};

const READ_SCRATCH_LEN: usize = 16_384;

/// Connected bidirectional daemon stream (`unix://` or `tcp://` with `TCP_NODELAY`).
#[derive(Debug)]
pub(super) enum ConnectedStream {
    Unix(UnixStream),
    Tcp(TcpStream),
}

/// Wire-ordered transport lifecycle and frame event sent from per-connection tasks to `WorkerActor`.
#[derive(Debug)]
pub(super) enum TransportEvent {
    Connected {
        machine: MachineName,
        conn_id: u64,
        stream: ConnectedStream,
    },
    Frame {
        machine: MachineName,
        conn_id: u64,
        frame: ServerFrame,
    },
    Disconnected {
        machine: MachineName,
        conn_id: u64,
        reason: String,
    },
}

/// Active transport state owned by `WorkerActor` for a single configured machine.
#[derive(Debug)]
pub(super) enum ActiveTransport {
    Dialing {
        conn_id: u64,
        cancel_tx: watch::Sender<bool>,
    },
    Connected {
        conn_id: u64,
        control_tx: mpsc::Sender<Vec<u8>>,
        input_tx: mpsc::Sender<Vec<u8>>,
        cancel_tx: watch::Sender<bool>,
        handshake_deadline: Option<Instant>,
    },
}

impl ActiveTransport {
    pub(super) const fn conn_id(&self) -> u64 {
        match self {
            Self::Dialing { conn_id, .. } | Self::Connected { conn_id, .. } => *conn_id,
        }
    }

    pub(super) fn cancel(&self) {
        match self {
            Self::Dialing { cancel_tx, .. } | Self::Connected { cancel_tx, .. } => {
                cancel_tx.send_replace(true);
            },
        }
    }

    pub(super) const fn handshake_deadline(&self) -> Option<Instant> {
        match self {
            Self::Dialing { .. } => None,
            Self::Connected {
                handshake_deadline, ..
            } => *handshake_deadline,
        }
    }

    pub(super) fn clear_handshake_deadline(&mut self) {
        if let Self::Connected {
            handshake_deadline, ..
        } = self
        {
            *handshake_deadline = None;
        }
    }
}

/// Dials a configured `unix://` or `tcp://` endpoint (enabling `TCP_NODELAY` on TCP streams).
pub(super) async fn dial_endpoint(endpoint: &MachineEndpoint) -> Result<ConnectedStream, String> {
    match endpoint {
        MachineEndpoint::Unix(unix_path) => UnixStream::connect(unix_path.as_path())
            .await
            .map(ConnectedStream::Unix)
            .map_err(|err| format!("failed to connect to {endpoint}: {err}")),
        MachineEndpoint::Tcp(tcp) => {
            let stream = match tcp.host() {
                TcpHost::Ip(ip) => TcpStream::connect(SocketAddr::new(*ip, tcp.port().get()))
                    .await
                    .map_err(|err| format!("failed to connect to {endpoint}: {err}"))?,
                TcpHost::Hostname(host) => TcpStream::connect((host.as_str(), tcp.port().get()))
                    .await
                    .map_err(|err| format!("failed to connect to {endpoint}: {err}"))?,
            };
            stream
                .set_nodelay(true)
                .map_err(|err| format!("failed to enable TCP_NODELAY for {endpoint}: {err}"))?;
            Ok(ConnectedStream::Tcp(stream))
        },
    }
}

/// Runs a cancellable dial attempt bounded by `dial_timeout` and reports the result on `event_tx`.
pub(super) async fn run_dial_task(
    machine: MachineName,
    conn_id: u64,
    endpoint: MachineEndpoint,
    dial_timeout: Duration,
    event_tx: mpsc::Sender<TransportEvent>,
    mut cancel_rx: watch::Receiver<bool>,
) {
    if *cancel_rx.borrow() {
        return;
    }

    let dial_result = tokio::select! {
        biased;
        () = wait_cancelled(&mut cancel_rx) => return,
        res = tokio::time::timeout(dial_timeout, dial_endpoint(&endpoint)) => res,
    };

    let event = match dial_result {
        Ok(Ok(stream)) => TransportEvent::Connected {
            machine,
            conn_id,
            stream,
        },
        Ok(Err(reason)) => TransportEvent::Disconnected {
            machine,
            conn_id,
            reason,
        },
        Err(_) => TransportEvent::Disconnected {
            machine,
            conn_id,
            reason: format!(
                "timed out dialing {endpoint} after {} ms",
                dial_timeout.as_millis()
            ),
        },
    };

    let _delivered = send_transport_or_cancel(&event_tx, &mut cancel_rx, event).await;
}

/// Incrementally decodes [`ServerFrame`]s from `reader` using [`FrameDecoder`] and forwards them
/// in strict wire order to `event_tx`.
pub(super) async fn run_transport_reader<R>(
    machine: MachineName,
    conn_id: u64,
    mut reader: R,
    event_tx: mpsc::Sender<TransportEvent>,
    mut cancel_rx: watch::Receiver<bool>,
) where
    R: AsyncRead + Unpin,
{
    let mut decoder = FrameDecoder::new();
    let mut scratch = vec![0_u8; READ_SCRATCH_LEN];

    loop {
        if *cancel_rx.borrow() {
            return;
        }

        let read_res = tokio::select! {
            biased;
            () = wait_cancelled(&mut cancel_rx) => return,
            res = reader.read(&mut scratch) => res,
        };

        match read_res {
            Ok(0) => {
                let reason = if decoder.buffered_len() > 0 {
                    format!(
                        "daemon closed stream mid-frame with {} trailing byte(s)",
                        decoder.buffered_len()
                    )
                } else {
                    "daemon closed connection (EOF)".to_owned()
                };
                let _delivered = send_transport_or_cancel(
                    &event_tx,
                    &mut cancel_rx,
                    TransportEvent::Disconnected {
                        machine,
                        conn_id,
                        reason,
                    },
                )
                .await;
                return;
            },
            Ok(n) => {
                decoder.extend_from_slice(&scratch[..n]);
                loop {
                    match decoder.decode_server_frame() {
                        Ok(Some(frame)) => {
                            if !send_transport_or_cancel(
                                &event_tx,
                                &mut cancel_rx,
                                TransportEvent::Frame {
                                    machine: machine.clone(),
                                    conn_id,
                                    frame,
                                },
                            )
                            .await
                            {
                                return;
                            }
                        },
                        Ok(None) => break,
                        Err(err) => {
                            let _delivered = send_transport_or_cancel(
                                &event_tx,
                                &mut cancel_rx,
                                TransportEvent::Disconnected {
                                    machine,
                                    conn_id,
                                    reason: format!("protocol frame decode error: {err}"),
                                },
                            )
                            .await;
                            return;
                        },
                    }
                }
            },
            Err(err) => {
                let _delivered = send_transport_or_cancel(
                    &event_tx,
                    &mut cancel_rx,
                    TransportEvent::Disconnected {
                        machine,
                        conn_id,
                        reason: format!("transport read error: {err}"),
                    },
                )
                .await;
                return;
            },
        }
    }
}

/// Writes encoded outbound frames to `writer`, strictly prioritizing `0x01` control and `0x04`
/// terminal ack frames ahead of `0x03` terminal input via `tokio::select! { biased; }`.
pub(super) async fn run_transport_writer<W>(
    machine: MachineName,
    conn_id: u64,
    mut writer: W,
    mut control_rx: mpsc::Receiver<Vec<u8>>,
    mut input_rx: mpsc::Receiver<Vec<u8>>,
    event_tx: mpsc::Sender<TransportEvent>,
    mut cancel_rx: watch::Receiver<bool>,
) where
    W: AsyncWrite + Unpin,
{
    let mut input_closed = false;

    loop {
        if *cancel_rx.borrow() {
            return;
        }

        let next_bytes = tokio::select! {
            biased;
            () = wait_cancelled(&mut cancel_rx) => return,
            ctrl = control_rx.recv() => {
                match ctrl {
                    Some(bytes) => bytes,
                    None => return,
                }
            }
            inp = input_rx.recv(), if !input_closed => {
                match inp {
                    Some(bytes) => bytes,
                    None => {
                        input_closed = true;
                        continue;
                    }
                }
            }
        };

        let write_res = tokio::select! {
            biased;
            () = wait_cancelled(&mut cancel_rx) => return,
            res = writer.write_all(&next_bytes) => res,
        };

        if let Err(err) = write_res {
            let _delivered =
                send_transport_or_cancel(&event_tx, &mut cancel_rx, TransportEvent::Disconnected {
                    machine,
                    conn_id,
                    reason: format!("transport write error: {err}"),
                })
                .await;
            return;
        }
    }
}

/// Sends `event` on `event_tx` unless `cancel_rx` fires first. Returns `true` if sent.
pub(super) async fn send_transport_or_cancel(
    event_tx: &mpsc::Sender<TransportEvent>,
    cancel_rx: &mut watch::Receiver<bool>,
    event: TransportEvent,
) -> bool {
    tokio::select! {
        biased;
        () = wait_cancelled(cancel_rx) => false,
        res = event_tx.send(event) => res.is_ok(),
    }
}

/// Resolves immediately once `cancel_rx` observes `true` or its sender is dropped.
pub(super) async fn wait_cancelled(cancel_rx: &mut watch::Receiver<bool>) {
    if *cancel_rx.borrow() {
        return;
    }
    loop {
        match cancel_rx.changed().await {
            Ok(()) if *cancel_rx.borrow() => return,
            Ok(()) => continue,
            Err(_) => return,
        }
    }
}

/// Sleeps until `deadline` when `Some`, or pends indefinitely when `None`.
///
/// Loops until `Instant::now() >= target` so a slightly early Tokio timer-wheel wakeup can never
/// cause `WorkerActor` to busy-spin on an unelapsed `std::time::Instant` deadline.
pub(super) async fn sleep_until_optional_instant(deadline: Option<Instant>) {
    match deadline {
        Some(target) => {
            let target_tokio = tokio::time::Instant::from_std(target);
            tokio::time::sleep_until(target_tokio).await;
            while let Some(remaining) = target.checked_duration_since(Instant::now()) {
                if remaining.is_zero() {
                    break;
                }
                tokio::time::sleep(remaining).await;
            }
        },
        None => core::future::pending::<()>().await,
    }
}
