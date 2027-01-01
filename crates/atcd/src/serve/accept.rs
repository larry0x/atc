use {
    super::state::{AcceptedPeer, CoordinatorEvent},
    crate::{
        fd_util::set_fd_cloexec,
        transport::{validate_peer_ip, verify_peer_uid_value},
    },
    core::time::Duration,
    std::{fs, path::PathBuf},
    tokio::{
        net::{TcpListener, UnixListener},
        sync::{mpsc, watch},
    },
};

const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);

/// Drops the bound Unix socket path while [`crate::transport::DaemonInstanceLock`] is still held
/// by [`super::DaemonServer`].
#[derive(Debug)]
pub(super) struct BoundUnixSocketGuard {
    pub(super) path: PathBuf,
}

impl Drop for BoundUnixSocketGuard {
    fn drop(&mut self) {
        if let Err(err) = fs::remove_file(&self.path)
            && err.kind() != std::io::ErrorKind::NotFound
        {
            tracing::debug!(
                path = %self.path.display(),
                %err,
                "failed to unlink atcd Unix socket on shutdown"
            );
        }
    }
}

pub(super) async fn run_unix_accept_loop(
    listener: UnixListener,
    coord_tx: mpsc::Sender<CoordinatorEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let expected_uid = nix::unistd::Uid::effective().as_raw();
    loop {
        let accept_res = tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|&stopped| stopped) => break,
            res = listener.accept() => res,
        };
        match accept_res {
            Ok((stream, _)) => {
                if let Err(err) = set_fd_cloexec(&stream) {
                    tracing::debug!(%err, "failed to set FD_CLOEXEC on accepted Unix client");
                    continue;
                }
                match stream.peer_cred() {
                    Ok(cred) => {
                        if let Err(err) = verify_peer_uid_value(expected_uid, cred.uid()) {
                            tracing::warn!(%err, "rejected Unix client with mismatched UID");
                            continue;
                        }
                    },
                    Err(err) => {
                        tracing::debug!(%err, "failed to read Unix client peer credentials");
                        continue;
                    },
                }
                if coord_tx
                    .send(CoordinatorEvent::Accepted(AcceptedPeer::Unix(stream)))
                    .await
                    .is_err()
                {
                    break;
                }
            },
            Err(err) => {
                tracing::debug!(%err, "Unix listener accept error");
                tokio::select! {
                    _ = shutdown_rx.wait_for(|&stopped| stopped) => break,
                    () = tokio::time::sleep(ACCEPT_ERROR_BACKOFF) => {},
                }
            },
        }
    }
}

pub(super) async fn run_tcp_accept_loop(
    listener: TcpListener,
    coord_tx: mpsc::Sender<CoordinatorEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    loop {
        let accept_res = tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|&stopped| stopped) => break,
            res = listener.accept() => res,
        };
        match accept_res {
            Ok((stream, peer_addr)) => {
                if let Err(err) = validate_peer_ip(peer_addr.ip()) {
                    tracing::warn!(%err, %peer_addr, "rejected TCP client from forbidden peer IP");
                    continue;
                }
                if let Err(err) = set_fd_cloexec(&stream) {
                    tracing::debug!(%err, "failed to set FD_CLOEXEC on accepted TCP client");
                    continue;
                }
                if let Err(err) = stream.set_nodelay(true) {
                    tracing::debug!(%err, "failed to enable TCP_NODELAY on accepted TCP client");
                }
                if coord_tx
                    .send(CoordinatorEvent::Accepted(AcceptedPeer::Tcp(stream)))
                    .await
                    .is_err()
                {
                    break;
                }
            },
            Err(err) => {
                tracing::debug!(%err, "TCP listener accept error");
                tokio::select! {
                    _ = shutdown_rx.wait_for(|&stopped| stopped) => break,
                    () = tokio::time::sleep(ACCEPT_ERROR_BACKOFF) => {},
                }
            },
        }
    }
}
