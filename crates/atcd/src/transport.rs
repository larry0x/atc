use {
    crate::{config::TcpListenTarget, error::DaemonError, fd_util::set_fd_cloexec},
    std::{
        fs::{self, OpenOptions, TryLockError},
        net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream},
        os::unix::{
            fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
            net::{UnixListener, UnixStream},
        },
        path::{Path, PathBuf},
    },
};

const PRIVATE_SOCKET_MODE: u32 = 0o600;
const PRIVATE_LOCK_FILE_MODE: u32 = 0o600;

/// Normalizes IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) to [`IpAddr::V4`].
pub const fn unmap_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(v4) => IpAddr::V4(v4),
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
    }
}

/// Returns `true` if `ip` belongs to Tailscale IPv4 CGNAT (`100.64.0.0/10`).
pub const fn is_tailscale_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, _, _] = ip.octets();
    a == 100 && (b & 0b1100_0000) == 0b0100_0000
}

/// Returns `true` if `ip` belongs to Tailscale IPv6 ULA (`fd7a:115c:a1e0::/48`).
pub const fn is_tailscale_ipv6(ip: Ipv6Addr) -> bool {
    let [s0, s1, s2, ..] = ip.segments();
    s0 == 0xfd7a && s1 == 0x115c && s2 == 0xa1e0
}

/// Returns `true` if `ip` (after unmapping `::ffff:a.b.c.d`) belongs to Tailscale IPv4 or IPv6 space.
pub const fn is_tailscale_ip(ip: IpAddr) -> bool {
    match unmap_ip(ip) {
        IpAddr::V4(v4) => is_tailscale_ipv4(v4),
        IpAddr::V6(v6) => is_tailscale_ipv6(v6),
    }
}

/// Returns `true` if `ip` belongs to Tailscale (`100.64.0.0/10`, `fd7a:115c:a1e0::/48`)
/// or loopback (`127.0.0.0/8`, `::1`).
pub const fn is_allowed_daemon_ip(ip: IpAddr) -> bool {
    match unmap_ip(ip) {
        IpAddr::V4(v4) => is_tailscale_ipv4(v4) || v4.is_loopback(),
        IpAddr::V6(v6) => is_tailscale_ipv6(v6) || v6.is_loopback(),
    }
}

/// Validates a configured TCP bind address against Section `5.1` allowed Tailscale and loopback ranges.
pub const fn validate_bind_ip(ip: IpAddr) -> Result<IpAddr, DaemonError> {
    let normalized = unmap_ip(ip);
    if is_allowed_daemon_ip(normalized) {
        Ok(normalized)
    } else {
        Err(DaemonError::ForbiddenBindIp { ip })
    }
}

/// Validates an accepted remote TCP peer IP address against Section `5.1` allowed ranges.
pub const fn validate_peer_ip(ip: IpAddr) -> Result<IpAddr, DaemonError> {
    let normalized = unmap_ip(ip);
    if is_allowed_daemon_ip(normalized) {
        Ok(normalized)
    } else {
        Err(DaemonError::ForbiddenPeerIp { ip })
    }
}

/// Pure filter extracting deduplicated Tailscale IP addresses assigned to `target_interface`.
///
/// Kernel-assigned non-Tailscale addresses on the same interface (such as IPv6 link-local `fe80::/10`)
/// are ignored, while an interface that is absent or carries zero Tailscale addresses fails closed with
/// [`DaemonError::InterfaceMissingTailscaleIp`].
pub fn filter_tailscale_interface_ips<'a>(
    target_interface: &str,
    entries: impl IntoIterator<Item = (&'a str, IpAddr)>,
) -> Result<Vec<IpAddr>, DaemonError> {
    let mut selected = Vec::new();
    for (iface_name, raw_ip) in entries {
        if iface_name == target_interface {
            let ip = unmap_ip(raw_ip);
            if is_tailscale_ip(ip) && !selected.contains(&ip) {
                selected.push(ip);
            }
        }
    }

    if selected.is_empty() {
        return Err(DaemonError::InterfaceMissingTailscaleIp {
            interface: target_interface.to_owned(),
        });
    }
    Ok(selected)
}

/// Queries OS network interfaces via `getifaddrs(3)` and returns all Tailscale IPs assigned to `interface`.
pub fn resolve_tailscale_interface_ips(interface: &str) -> Result<Vec<IpAddr>, DaemonError> {
    let addrs = nix::ifaddrs::getifaddrs().map_err(|source| DaemonError::Nix {
        context: "enumerating network interfaces via getifaddrs",
        source,
    })?;

    let mut collected: Vec<(String, IpAddr)> = Vec::new();
    for entry in addrs {
        let Some(storage) = entry.address else {
            continue;
        };
        if let Some(v4) = storage.as_sockaddr_in() {
            collected.push((entry.interface_name, IpAddr::V4(v4.ip())));
        } else if let Some(v6) = storage.as_sockaddr_in6() {
            collected.push((entry.interface_name, IpAddr::V6(v6.ip())));
        }
    }

    filter_tailscale_interface_ips(
        interface,
        collected
            .iter()
            .map(|(iface_name, ip)| (iface_name.as_str(), *ip)),
    )
}

/// Resolves a [`TcpListenTarget`] to validated [`SocketAddr`] endpoints ready for `TcpListener::bind`.
pub fn resolve_tcp_listen_addrs(target: &TcpListenTarget) -> Result<Vec<SocketAddr>, DaemonError> {
    match target {
        TcpListenTarget::Addresses { addrs, port } => {
            let mut out = Vec::with_capacity(addrs.len());
            for &ip in addrs {
                let valid = validate_bind_ip(ip)?;
                let sock_addr = SocketAddr::new(valid, *port);
                if !out.contains(&sock_addr) {
                    out.push(sock_addr);
                }
            }
            Ok(out)
        },
        TcpListenTarget::Interface { interface, port } => {
            let ips = resolve_tailscale_interface_ips(interface)?;
            Ok(ips
                .into_iter()
                .map(|ip| SocketAddr::new(ip, *port))
                .collect())
        },
    }
}

/// Binds TCP listeners for every resolved address of `target`.
pub fn bind_validated_tcp_listeners(
    target: &TcpListenTarget,
) -> Result<Vec<TcpListener>, DaemonError> {
    let socket_addrs = resolve_tcp_listen_addrs(target)?;
    let mut listeners = Vec::with_capacity(socket_addrs.len());
    for addr in socket_addrs {
        let listener = TcpListener::bind(addr).map_err(|source| DaemonError::Io {
            context: "binding Tailnet/loopback TCP listener",
            source,
        })?;
        listeners.push(listener);
    }
    Ok(listeners)
}

/// Accepts one incoming TCP stream and verifies its remote peer IP belongs to Tailscale or loopback.
///
/// Connections from forbidden peer IPs are dropped immediately before returning [`DaemonError::ForbiddenPeerIp`].
pub fn accept_verified_tcp_peer(
    listener: &TcpListener,
) -> Result<(TcpStream, SocketAddr), DaemonError> {
    let (stream, peer_addr) = listener.accept().map_err(|source| DaemonError::Io {
        context: "accepting TCP client connection",
        source,
    })?;
    let normalized_ip = validate_peer_ip(peer_addr.ip())?;
    Ok((stream, SocketAddr::new(normalized_ip, peer_addr.port())))
}

/// Exclusive advisory file lock held on `$XDG_STATE_HOME/atc/daemon/atcd.lock` for the entire
/// lifetime of an active `atcd serve` instance.
///
/// Configured with `FD_CLOEXEC` so detached holder subprocesses never inherit the lock descriptor,
/// and released automatically by the OS kernel even after `SIGKILL`.
#[derive(Debug)]
pub struct DaemonInstanceLock {
    file: fs::File,
    lock_path: PathBuf,
    parent_dir: PathBuf,
}

impl Drop for DaemonInstanceLock {
    fn drop(&mut self) {
        if let Err(err) = self.file.unlock() {
            tracing::debug!(
                path = %self.lock_path.display(),
                %err,
                "failed to unlock daemon instance lock file on drop"
            );
        }
    }
}

impl DaemonInstanceLock {
    /// Verifies the mode-`0700` parent directory and acquires a non-blocking exclusive `flock` on `lock_path`.
    ///
    /// Returns [`DaemonError::SocketAlreadyInUse`] immediately if another live `atcd serve` process
    /// holds the lock.
    pub fn acquire(lock_path: &Path) -> Result<Self, DaemonError> {
        let parent_dir = verify_private_socket_parent_dir(lock_path)?;

        match fs::symlink_metadata(lock_path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(DaemonError::SymlinkStatePath {
                        path: lock_path.to_path_buf(),
                    });
                }
                if !meta.file_type().is_file() {
                    return Err(DaemonError::CorruptPersistedState {
                        context: "inspecting daemon instance lock file",
                        detail: format!("'{}' is not a regular file", lock_path.display()),
                    });
                }
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {},
            Err(source) => {
                return Err(DaemonError::PathIo {
                    context: "inspecting daemon instance lock path",
                    path: lock_path.to_path_buf(),
                    source,
                });
            },
        }

        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(PRIVATE_LOCK_FILE_MODE)
            .open(lock_path)
            .map_err(|source| DaemonError::PathIo {
                context: "opening daemon instance lock file",
                path: lock_path.to_path_buf(),
                source,
            })?;
        set_fd_cloexec(&file)?;

        let post_meta = fs::symlink_metadata(lock_path).map_err(|source| DaemonError::PathIo {
            context: "verifying opened daemon instance lock path",
            path: lock_path.to_path_buf(),
            source,
        })?;
        if post_meta.file_type().is_symlink() {
            return Err(DaemonError::SymlinkStatePath {
                path: lock_path.to_path_buf(),
            });
        }
        match file.try_lock() {
            Ok(()) => {},
            Err(TryLockError::WouldBlock) => {
                return Err(DaemonError::SocketAlreadyInUse {
                    path: lock_path.to_path_buf(),
                });
            },
            Err(TryLockError::Error(source)) => {
                return Err(DaemonError::PathIo {
                    context: "acquiring exclusive flock on daemon instance lock file",
                    path: lock_path.to_path_buf(),
                    source,
                });
            },
        }

        fs::set_permissions(
            lock_path,
            fs::Permissions::from_mode(PRIVATE_LOCK_FILE_MODE),
        )
        .map_err(|source| DaemonError::PathIo {
            context: "setting mode 0600 on daemon instance lock file",
            path: lock_path.to_path_buf(),
            source,
        })?;

        Ok(Self {
            file,
            lock_path: lock_path.to_path_buf(),
            parent_dir: parent_dir.to_path_buf(),
        })
    }

    pub fn lock_path(&self) -> &Path {
        &self.lock_path
    }
}

/// Binds a mode-`0600`, `FD_CLOEXEC` Unix domain socket listener at `socket_path` while `lock`
/// guarantees exclusive ownership of the parent daemon directory.
///
/// Any pre-existing socket inode at `socket_path` is guaranteed stale because `lock` is held
/// exclusively by this process, avoiding blocking `UnixStream::connect` probes.
pub fn bind_private_unix_listener_under_lock(
    socket_path: &Path,
    lock: &DaemonInstanceLock,
) -> Result<UnixListener, DaemonError> {
    let parent_dir = verify_private_socket_parent_dir(socket_path)?;
    if parent_dir != lock.parent_dir {
        return Err(DaemonError::InvalidConfig {
            reason: format!(
                "Unix socket '{}' does not reside in locked daemon directory '{}'",
                socket_path.display(),
                lock.parent_dir.display()
            ),
        });
    }

    match fs::symlink_metadata(socket_path) {
        Ok(existing_meta) => {
            if !existing_meta.file_type().is_socket() {
                return Err(DaemonError::ExistingPathNotSocket {
                    path: socket_path.to_path_buf(),
                });
            }
            fs::remove_file(socket_path).map_err(|source| DaemonError::PathIo {
                context: "removing stale Unix socket under daemon instance lock",
                path: socket_path.to_path_buf(),
                source,
            })?;
        },
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {},
        Err(source) => {
            return Err(DaemonError::PathIo {
                context: "inspecting existing Unix socket path under daemon instance lock",
                path: socket_path.to_path_buf(),
                source,
            });
        },
    }

    let listener = UnixListener::bind(socket_path).map_err(|source| DaemonError::PathIo {
        context: "binding Unix domain socket under daemon instance lock",
        path: socket_path.to_path_buf(),
        source,
    })?;
    if let Err(err) = set_fd_cloexec(&listener) {
        if let Err(rm_err) = fs::remove_file(socket_path) {
            tracing::debug!(%rm_err, path = %socket_path.display(), "failed to unlink Unix socket after FD_CLOEXEC error");
        }
        return Err(err);
    }
    if let Err(source) =
        fs::set_permissions(socket_path, fs::Permissions::from_mode(PRIVATE_SOCKET_MODE))
    {
        if let Err(rm_err) = fs::remove_file(socket_path) {
            tracing::debug!(%rm_err, path = %socket_path.display(), "failed to unlink Unix socket after chmod error");
        }
        return Err(DaemonError::PathIo {
            context: "setting mode 0600 on Unix domain socket",
            path: socket_path.to_path_buf(),
            source,
        });
    }

    Ok(listener)
}

fn verify_private_socket_parent_dir(target_path: &Path) -> Result<&Path, DaemonError> {
    if !target_path.is_absolute() {
        return Err(DaemonError::InvalidConfig {
            reason: format!(
                "Unix socket/lock path '{}' must be an absolute path",
                target_path.display()
            ),
        });
    }
    let Some(parent_dir) = target_path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
    else {
        return Err(DaemonError::InvalidConfig {
            reason: format!(
                "Unix socket/lock path '{}' has no parent directory",
                target_path.display()
            ),
        });
    };

    let parent_meta = fs::symlink_metadata(parent_dir).map_err(|source| DaemonError::PathIo {
        context: "inspecting Unix socket parent directory",
        path: parent_dir.to_path_buf(),
        source,
    })?;
    if parent_meta.file_type().is_symlink() {
        return Err(DaemonError::SymlinkStatePath {
            path: parent_dir.to_path_buf(),
        });
    }
    if !parent_meta.file_type().is_dir() {
        return Err(DaemonError::StatePathNotDirectory {
            path: parent_dir.to_path_buf(),
        });
    }

    let expected_uid = nix::unistd::Uid::effective().as_raw();
    let actual_uid = parent_meta.uid();
    let actual_mode = parent_meta.mode() & 0o777;
    if actual_uid != expected_uid || (actual_mode & 0o077) != 0 {
        return Err(DaemonError::InsecureSocketParentDir {
            socket_path: target_path.to_path_buf(),
            parent_dir: parent_dir.to_path_buf(),
            expected_uid,
            actual_uid,
            actual_mode,
        });
    }
    Ok(parent_dir)
}

/// Binds a mode-`0600` Unix domain socket listener inside a verified mode-`0700` parent directory.
///
/// - Refuses to bind if `socket_path`'s parent directory is a symlink, is owned by a different UID,
///   or permits group/other access (`(mode & 0o077) != 0`).
/// - Acquires an exclusive advisory lock (`flock`) on the verified parent directory across the
///   liveness probe, stale-socket removal, `bind`, and mode-`0600` permission assignment so
///   concurrent callers cannot unlink a newly bound live socket.
/// - If `socket_path` already exists as a live listening socket, fails with [`DaemonError::SocketAlreadyInUse`]
///   without unlinking the active daemon's socket.
/// - If `socket_path` exists as a stale (`ConnectionRefused`) socket inode from an earlier crash,
///   unlinks the stale inode before binding.
/// - If `socket_path` exists as a regular file, directory, or symlink, fails with [`DaemonError::ExistingPathNotSocket`].
pub fn bind_private_unix_listener(socket_path: &Path) -> Result<UnixListener, DaemonError> {
    if !socket_path.is_absolute() {
        return Err(DaemonError::InvalidConfig {
            reason: format!(
                "Unix socket path '{}' must be an absolute path",
                socket_path.display()
            ),
        });
    }
    let Some(parent_dir) = socket_path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
    else {
        return Err(DaemonError::InvalidConfig {
            reason: format!(
                "Unix socket path '{}' has no parent directory",
                socket_path.display()
            ),
        });
    };

    let parent_meta = fs::symlink_metadata(parent_dir).map_err(|source| DaemonError::PathIo {
        context: "inspecting Unix socket parent directory",
        path: parent_dir.to_path_buf(),
        source,
    })?;
    if parent_meta.file_type().is_symlink() {
        return Err(DaemonError::SymlinkStatePath {
            path: parent_dir.to_path_buf(),
        });
    }
    if !parent_meta.file_type().is_dir() {
        return Err(DaemonError::StatePathNotDirectory {
            path: parent_dir.to_path_buf(),
        });
    }

    let expected_uid = nix::unistd::Uid::effective().as_raw();
    let actual_uid = parent_meta.uid();
    let actual_mode = parent_meta.mode() & 0o777;
    if actual_uid != expected_uid || (actual_mode & 0o077) != 0 {
        return Err(DaemonError::InsecureSocketParentDir {
            socket_path: socket_path.to_path_buf(),
            parent_dir: parent_dir.to_path_buf(),
            expected_uid,
            actual_uid,
            actual_mode,
        });
    }

    // Hold an exclusive advisory lock on `parent_dir`'s open file description across the entire
    // stale-socket probe, removal, bind, and permission update so concurrent starters serialize.
    let parent_dir_file = fs::File::open(parent_dir).map_err(|source| DaemonError::PathIo {
        context: "opening Unix socket parent directory for synchronization",
        path: parent_dir.to_path_buf(),
        source,
    })?;
    parent_dir_file
        .lock()
        .map_err(|source| DaemonError::PathIo {
            context: "locking Unix socket parent directory",
            path: parent_dir.to_path_buf(),
            source,
        })?;

    let locked_meta = parent_dir_file
        .metadata()
        .map_err(|source| DaemonError::PathIo {
            context: "verifying locked Unix socket parent directory",
            path: parent_dir.to_path_buf(),
            source,
        })?;
    if !locked_meta.file_type().is_dir() {
        return Err(DaemonError::StatePathNotDirectory {
            path: parent_dir.to_path_buf(),
        });
    }
    if locked_meta.dev() != parent_meta.dev() || locked_meta.ino() != parent_meta.ino() {
        return Err(DaemonError::SymlinkStatePath {
            path: parent_dir.to_path_buf(),
        });
    }
    let locked_uid = locked_meta.uid();
    let locked_mode = locked_meta.mode() & 0o777;
    if locked_uid != expected_uid || (locked_mode & 0o077) != 0 {
        return Err(DaemonError::InsecureSocketParentDir {
            socket_path: socket_path.to_path_buf(),
            parent_dir: parent_dir.to_path_buf(),
            expected_uid,
            actual_uid: locked_uid,
            actual_mode: locked_mode,
        });
    }

    match fs::symlink_metadata(socket_path) {
        Ok(existing_meta) => {
            if !existing_meta.file_type().is_socket() {
                return Err(DaemonError::ExistingPathNotSocket {
                    path: socket_path.to_path_buf(),
                });
            }
            match UnixStream::connect(socket_path) {
                Ok(_live_peer) => {
                    return Err(DaemonError::SocketAlreadyInUse {
                        path: socket_path.to_path_buf(),
                    });
                },
                Err(err)
                    if matches!(
                        err.kind(),
                        std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotFound
                    ) =>
                {
                    if err.kind() == std::io::ErrorKind::ConnectionRefused {
                        fs::remove_file(socket_path).map_err(|source| DaemonError::PathIo {
                            context: "removing stale Unix socket file",
                            path: socket_path.to_path_buf(),
                            source,
                        })?;
                    }
                },
                Err(source) => {
                    return Err(DaemonError::PathIo {
                        context: "probing existing Unix socket file",
                        path: socket_path.to_path_buf(),
                        source,
                    });
                },
            }
        },
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {},
        Err(source) => {
            return Err(DaemonError::PathIo {
                context: "inspecting existing Unix socket path",
                path: socket_path.to_path_buf(),
                source,
            });
        },
    }

    let listener = UnixListener::bind(socket_path).map_err(|source| DaemonError::PathIo {
        context: "binding Unix domain socket",
        path: socket_path.to_path_buf(),
        source,
    })?;

    if let Err(source) =
        fs::set_permissions(socket_path, fs::Permissions::from_mode(PRIVATE_SOCKET_MODE))
    {
        if let Err(rm_err) = fs::remove_file(socket_path) {
            tracing::debug!(%rm_err, path = %socket_path.display(), "failed to unlink Unix socket after chmod error");
        }
        return Err(DaemonError::PathIo {
            context: "setting mode 0600 on Unix domain socket",
            path: socket_path.to_path_buf(),
            source,
        });
    }

    drop(parent_dir_file);
    Ok(listener)
}

/// Pure UID equality guard enforcing that a Unix domain socket peer shares `atcd`'s effective UID.
pub const fn verify_peer_uid_value(expected_uid: u32, peer_uid: u32) -> Result<(), DaemonError> {
    if peer_uid == expected_uid {
        Ok(())
    } else {
        Err(DaemonError::PeerUidMismatch {
            expected_uid,
            peer_uid,
        })
    }
}

/// Reads the remote peer effective UID of a connected [`UnixStream`] (`LOCAL_PEERCRED` on macOS, `SO_PEERCRED` on Linux).
pub fn read_unix_peer_uid(stream: &UnixStream) -> Result<u32, DaemonError> {
    #[cfg(target_os = "macos")]
    {
        let cred = nix::sys::socket::getsockopt(stream, nix::sys::socket::sockopt::LocalPeerCred)
            .map_err(|source| DaemonError::Nix {
            context: "reading Unix peer credentials via LOCAL_PEERCRED",
            source,
        })?;
        Ok(cred.uid())
    }

    #[cfg(target_os = "linux")]
    {
        let cred = nix::sys::socket::getsockopt(stream, nix::sys::socket::sockopt::PeerCredentials)
            .map_err(|source| DaemonError::Nix {
                context: "reading Unix peer credentials via SO_PEERCRED",
                source,
            })?;
        Ok(cred.uid())
    }
}

/// Verifies that `stream`'s remote peer effective UID equals `atcd`'s `geteuid()`.
pub fn verify_unix_peer_uid(stream: &UnixStream) -> Result<u32, DaemonError> {
    let expected_uid = nix::unistd::Uid::effective().as_raw();
    let peer_uid = read_unix_peer_uid(stream)?;
    verify_peer_uid_value(expected_uid, peer_uid)?;
    Ok(peer_uid)
}

/// Accepts one incoming [`UnixStream`] and verifies its peer effective UID matches `geteuid()`,
/// closing the stream immediately upon mismatch.
pub fn accept_verified_unix_peer(listener: &UnixListener) -> Result<UnixStream, DaemonError> {
    let (stream, _) = listener.accept().map_err(|source| DaemonError::Io {
        context: "accepting Unix domain socket connection",
        source,
    })?;
    let _ = verify_unix_peer_uid(&stream)?;
    Ok(stream)
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::paths::AtcdPaths,
        std::io::{Read, Write},
    };

    #[test]
    fn tailscale_and_loopback_cidr_boundaries_are_enforced_precisely() {
        let allowed = [
            "100.64.0.0",
            "100.64.0.1",
            "100.100.50.25",
            "100.127.255.255",
            "127.0.0.1",
            "127.255.255.254",
            "::1",
            "fd7a:115c:a1e0::1",
            "fd7a:115c:a1e0:ffff:ffff:ffff:ffff:ffff",
            "::ffff:100.64.0.12",
            "::ffff:127.0.0.1",
        ];
        for literal in allowed {
            let ip: IpAddr = literal.parse().expect("valid IP literal");
            assert!(
                validate_bind_ip(ip).is_ok(),
                "expected {literal} to be allowed for bind"
            );
            assert!(
                validate_peer_ip(ip).is_ok(),
                "expected {literal} to be allowed for peer"
            );
        }

        let forbidden = [
            "0.0.0.0",
            "::",
            "::ffff:0.0.0.0",
            "100.63.255.255",
            "100.128.0.0",
            "10.0.0.1",
            "172.16.0.1",
            "192.168.1.1",
            "::ffff:192.168.1.1",
            "8.8.8.8",
            "fe80::1",
            "fd7a:115c:a1df:ffff:ffff:ffff:ffff:ffff",
            "fd7a:115c:a1e1::1",
            "2001:4860:4860::8888",
        ];
        for literal in forbidden {
            let ip: IpAddr = literal.parse().expect("valid IP literal");
            assert!(
                matches!(
                    validate_bind_ip(ip),
                    Err(DaemonError::ForbiddenBindIp { .. })
                ),
                "expected {literal} to be rejected for bind"
            );
            assert!(
                matches!(
                    validate_peer_ip(ip),
                    Err(DaemonError::ForbiddenPeerIp { .. })
                ),
                "expected {literal} to be rejected for peer"
            );
        }
    }

    #[test]
    fn interface_filter_ignores_link_local_and_rejects_non_tailscale_interfaces()
    -> Result<(), DaemonError> {
        let entries: Vec<(&str, IpAddr)> = vec![
            ("eth0", "192.168.1.20".parse().expect("ip")),
            ("eth0", "fe80::1234".parse().expect("ip")),
            ("tailscale0", "fe80::abcd".parse().expect("ip")),
            ("tailscale0", "100.90.1.2".parse().expect("ip")),
            ("tailscale0", "fd7a:115c:a1e0::42".parse().expect("ip")),
            ("tailscale0", "100.90.1.2".parse().expect("ip")),
        ];

        let ts_ips = filter_tailscale_interface_ips("tailscale0", entries.iter().copied())?;
        assert_eq!(ts_ips, vec![
            "100.90.1.2".parse::<IpAddr>().expect("ip"),
            "fd7a:115c:a1e0::42".parse::<IpAddr>().expect("ip"),
        ]);

        assert!(matches!(
            filter_tailscale_interface_ips("eth0", entries.iter().copied()),
            Err(DaemonError::InterfaceMissingTailscaleIp { interface }) if interface == "eth0"
        ));
        assert!(matches!(
            filter_tailscale_interface_ips("nonexistent0", entries.iter().copied()),
            Err(DaemonError::InterfaceMissingTailscaleIp { interface }) if interface == "nonexistent0"
        ));
        Ok(())
    }

    #[test]
    fn peer_uid_guard_accepts_same_uid_and_rejects_mismatched_uid() {
        assert!(verify_peer_uid_value(501, 501).is_ok());
        assert!(matches!(
            verify_peer_uid_value(501, 502),
            Err(DaemonError::PeerUidMismatch {
                expected_uid: 501,
                peer_uid: 502,
            })
        ));
    }

    #[test]
    fn unix_listener_enforces_0700_parent_0600_socket_peercred_and_live_vs_stale_cleanup()
    -> Result<(), Box<dyn core::error::Error>> {
        // Use a short `/tmp` root so Unix `sun_path` stays well under the 104-byte macOS limit.
        let root = std::path::PathBuf::from(format!("/tmp/atc-u-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root)?;

        // 1. Binding inside a `0755` directory must be rejected.
        let insecure_dir = root.join("open");
        fs::create_dir_all(&insecure_dir)?;
        fs::set_permissions(&insecure_dir, fs::Permissions::from_mode(0o755))?;
        assert!(matches!(
            bind_private_unix_listener(&insecure_dir.join("atcd.sock")),
            Err(DaemonError::InsecureSocketParentDir { .. })
        ));

        // 2. Proper `0700` state hierarchy binds a `0600` socket and verifies `peercred`.
        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        // Regular file at `unix_socket_path` must not be unlinked.
        fs::write(&paths.unix_socket_path, b"not-a-socket")?;
        assert!(matches!(
            bind_private_unix_listener(&paths.unix_socket_path),
            Err(DaemonError::ExistingPathNotSocket { .. })
        ));
        fs::remove_file(&paths.unix_socket_path)?;

        let listener = bind_private_unix_listener(&paths.unix_socket_path)?;
        let sock_mode = fs::symlink_metadata(&paths.unix_socket_path)?
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(sock_mode, 0o600);

        // Second bind while `listener` is alive must fail with `SocketAlreadyInUse` without unlinking.
        assert!(matches!(
            bind_private_unix_listener(&paths.unix_socket_path),
            Err(DaemonError::SocketAlreadyInUse { .. })
        ));
        // Drain the closed liveness-probe connection queued by the second bind attempt.
        let mut probe_stream = accept_verified_unix_peer(&listener)?;
        let mut probe_eof = [0_u8; 1];
        assert_eq!(probe_stream.read(&mut probe_eof)?, 0);

        let mut client = UnixStream::connect(&paths.unix_socket_path)?;
        let mut accepted = accept_verified_unix_peer(&listener)?;
        client.write_all(b"ping")?;
        let mut buf = [0_u8; 4];
        accepted.read_exact(&mut buf)?;
        assert_eq!(&buf, b"ping");

        // Drop `listener` while leaving the stale socket inode on disk; re-binding must clean it up.
        drop(accepted);
        drop(client);
        drop(listener);
        assert!(paths.unix_socket_path.exists());

        let rebound = bind_private_unix_listener(&paths.unix_socket_path)?;
        drop(rebound);

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn concurrent_binds_against_stale_socket_elect_single_live_listener()
    -> Result<(), Box<dyn core::error::Error>> {
        use std::sync::{Arc, Barrier};

        const CONTENDERS: usize = 8;

        let root = std::path::PathBuf::from(format!("/tmp/atc-uc-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        // Leave a stale (`ConnectionRefused`) socket inode on disk before the race starts.
        let initial = bind_private_unix_listener(&paths.unix_socket_path)?;
        drop(initial);
        assert!(paths.unix_socket_path.exists());

        let barrier = Arc::new(Barrier::new(CONTENDERS));
        let mut handles = Vec::with_capacity(CONTENDERS);
        for _ in 0..CONTENDERS {
            let barrier = Arc::clone(&barrier);
            let sock_path = paths.unix_socket_path.clone();
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                bind_private_unix_listener(&sock_path)
            }));
        }

        let mut winners = Vec::new();
        let mut already_in_use = 0_usize;
        for handle in handles {
            match handle.join().expect("contender thread should not panic") {
                Ok(listener) => winners.push(listener),
                Err(DaemonError::SocketAlreadyInUse { .. }) => {
                    already_in_use += 1;
                },
                Err(unexpected) => {
                    panic!("unexpected error from concurrent bind: {unexpected}");
                },
            }
        }

        assert_eq!(winners.len(), 1, "exactly one concurrent starter may bind");
        assert_eq!(already_in_use, CONTENDERS - 1);

        let winner = &winners[0];
        let mut client = UnixStream::connect(&paths.unix_socket_path)?;
        client.write_all(b"alive")?;
        drop(client);

        // Drain any closed 0-byte liveness-probe connections and verify our `"alive"` payload
        // arrives on `winner`, proving `winner`'s socket was never unlinked by another contender.
        let mut saw_payload = false;
        for _ in 0..CONTENDERS {
            let mut stream = accept_verified_unix_peer(winner)?;
            let mut buf = Vec::new();
            stream.read_to_end(&mut buf)?;
            if !buf.is_empty() {
                assert_eq!(buf, b"alive");
                saw_payload = true;
                break;
            }
        }
        assert!(
            saw_payload,
            "winning UnixListener must still receive traffic at socket_path"
        );

        drop(winners);
        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn loopback_tcp_listener_accepts_verified_loopback_peer()
    -> Result<(), Box<dyn core::error::Error>> {
        let target = TcpListenTarget::Addresses {
            addrs: vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
            port: 0,
        };
        // Direct bind on ephemeral port `0` via `TcpListener::bind` + `accept_verified_tcp_peer`.
        let resolved_ip = validate_bind_ip(match &target {
            TcpListenTarget::Addresses { addrs, .. } => addrs[0],
            TcpListenTarget::Interface { .. } => unreachable!(),
        })?;
        let listener = TcpListener::bind(SocketAddr::new(resolved_ip, 0))?;
        let local_addr = listener.local_addr()?;

        let mut client = TcpStream::connect(local_addr)?;
        let (mut server_stream, verified_peer) = accept_verified_tcp_peer(&listener)?;
        assert_eq!(verified_peer.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));

        client.write_all(b"ok")?;
        let mut buf = [0_u8; 2];
        server_stream.read_exact(&mut buf)?;
        assert_eq!(&buf, b"ok");
        Ok(())
    }

    #[test]
    fn daemon_instance_lock_enforces_exclusivity_cloexec_and_stale_socket_rebind()
    -> Result<(), Box<dyn core::error::Error>> {
        use std::process::{Command, Stdio};

        let root = std::path::PathBuf::from(format!("/tmp/atc-lk-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        // 1. First holder acquires `atcd.lock`; second contender fails immediately with `SocketAlreadyInUse`.
        let lock1 = DaemonInstanceLock::acquire(&paths.daemon_lock_path)?;
        let lock_mode = fs::symlink_metadata(&paths.daemon_lock_path)?
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(lock_mode, 0o600);
        assert!(matches!(
            DaemonInstanceLock::acquire(&paths.daemon_lock_path),
            Err(DaemonError::SocketAlreadyInUse { .. })
        ));

        // 2. Bind `atcd.sock` under the lock, then spawn a child process while holding `lock1`:
        //    because `lock1` has `FD_CLOEXEC`, dropping `lock1` releases the lock even while the
        //    child continues sleeping.
        let listener1 = bind_private_unix_listener_under_lock(&paths.unix_socket_path, &lock1)?;
        let mut child = Command::new("/bin/sh")
            .args(["-c", "sleep 5"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;

        drop(listener1);
        drop(lock1);

        // 3. Re-acquiring `atcd.lock` succeeds immediately despite the live child and unlinks the stale `atcd.sock`.
        let lock2 = DaemonInstanceLock::acquire(&paths.daemon_lock_path)?;
        assert!(paths.unix_socket_path.exists());
        let listener2 = bind_private_unix_listener_under_lock(&paths.unix_socket_path, &lock2)?;

        let mut client = UnixStream::connect(&paths.unix_socket_path)?;
        let mut accepted = accept_verified_unix_peer(&listener2)?;
        client.write_all(b"hi")?;
        let mut buf = [0_u8; 2];
        accepted.read_exact(&mut buf)?;
        assert_eq!(&buf, b"hi");

        let _ = child.kill();
        let _ = child.wait();
        drop(accepted);
        drop(client);
        drop(listener2);
        drop(lock2);
        fs::remove_dir_all(&root)?;
        Ok(())
    }
}
