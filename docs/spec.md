# ATC — System and Product Specification

## 1. Purpose and Scope

**ATC (Agent Traffic Control)** is a distributed desktop application for supervising concurrent coding agents and interactive terminal sessions across machines inside a Tailscale network (tailnet), paired with an integrated workspace file editor and Git diff inspector.

ATC consists of two executables built from a single Rust workspace:

- **`atcd`**: a headless daemon executing on each machine in the tailnet, responsible for persisting workspaces, supervising detached POSIX (Portable Operating System Interface) PTY (Pseudo-Terminal) sessions and ACP (Agent Client Protocol) agent harness subprocesses, watching workspace directories, and serving file and Git operations over a framed RPC (Remote Procedure Call) protocol.
- **`atc`**: a native GPU (Graphics Processing Unit)-accelerated desktop GUI (Graphical User Interface) client built directly on **GPUI (Graphics Processing Unit-accelerated User Interface)**, capable of connecting concurrently to one or more `atcd` instances across the tailnet.

### 1.1 Target Platforms

ATC targets exclusively the following three Unix platforms, _assuming a POSIX-compliant OS (Operating System) kernel, UTF-8 (Unicode Transformation Format — 8-bit) filesystem paths, and an active Tailscale daemon (`tailscaled`) for cross-machine networking_:

- `aarch64-darwin` (Apple Silicon macOS)
- `aarch64-linux` (`64`-bit ARM (Advanced RISC Machines) Linux)
- `x86_64-linux` (`64`-bit x86 Linux)

Microsoft Windows is permanently out of scope. Windows compatibility abstractions (such as ConPTY, Named Pipes, or Windows Registry lookups) are not necessary in the codebase.

### 1.2 Architectural Principles

1. **Fixed, minimal feature surface**: ATC implements solely the workflow defined in this specification. It exposes one session backend (`atcd`), one window layout with a user-toggled split or merged tab strip, two session tab categories (`Terminal` and `Agent`), and one fixed right-hand code and Git diff pane.
2. **Nix-native reproducibility**: Development toolchains, linters, formatters, builds, and service definitions are managed declaratively through Nix flakes. Configuration files are strictly read-only at runtime so they can be authored by NixOS, `nix-darwin`, and `home-manager` without runtime mutation. Mutable runtime data lives exclusively under `$XDG_STATE_HOME/atc/` per the XDG (Cross-Desktop Group) Base Directory Specification.
3. **Pure ACP agent integration**: `atcd` communicates with coding agent harnesses exclusively over standard ACP stdio JSON-RPC (JavaScript Object Notation Remote Procedure Call) (`agent-client-protocol-schema`), spawning ACP-compatible executables directly without an intermediate PTY or TUI (Terminal User Interface) wrapper and transmitting user prompts verbatim without injected system prompts or custom MCP (Model Context Protocol) sidecars.
4. **Compile-time-enforced design system**: All UI (User Interface) panels in `atc` are written in pure Rust GPUI against a closed set of typography, spacing, corner-radius, and semantic color tokens inside `crates/atc/src/design/`. Feature modules cannot construct arbitrary pixel font sizes, arbitrary padding dimensions, or raw hexadecimal colors.

### 1.3 Explicit Non-Goals (Permanently Excluded)

The following capabilities—present in general-purpose multi-backend agent multiplexers—are excluded from ATC at this time:

- Multiple selectable terminal backends (no `tmux`, `herdr`, `herdr-core`, `rex`, or `t3` adapters).
- Harness-specific non-ACP protocol translation layers (solely harnesses speaking ACP natively are supported).
- In-app binary self-updating.
- Cloud sandbox provisioning and local VM (Virtual Machine) orchestration.
- Autonomous background coordinator bots, scheduled scripting engines, and end-user UI plugin/mod runtimes (no embedded Luau or scripting runtime).
- Multiple switchable window layout presets or user-draggable split-tree window rearrangement.
- Arbitrary-URL (Uniform Resource Locator) embedded web browser tabs and embedded `code serve-web` WebViews.
- Long-term conversation transcript warehousing inside ATC (conversation persistence belongs to each agent harness).
- Automatic post-reboot command re-execution or automatic post-reboot agent turn continuation.
- Public internet relays, Bluetooth discovery, QR (Quick Response) pairing, self-signed TLS (Transport Layer Security) certificate authorities, web session sharing, voice dictation, sound effects, window-edge lighting, and demo mode.

### 1.4 Deferred Roadmap Items (Out of Initial Scope, Accommodated by Design)

The following items are excluded from version `1`, while the architecture preserves clean boundaries so they can be added later without redesigning the core protocol or daemon:

1. **Application-layer Tailnet peer authentication**: Version `1` relies on Tailscale WireGuard network authentication and Tailscale ACL (Access Control List) rules, _assuming a trusted single-user tailnet_. The wire handshake reserves an optional `auth_token` field so pre-shared bearer tokens or `tailscaled` local `WhoIs` peer-identity verification can be enabled later without breaking wire compatibility.
2. **Mobile tailnet clients (iOS and Android)**: Because `atcd` owns all workspace and live-tab records and serves them directly over the tailnet TCP (Transmission Control Protocol) listener, a future mobile client on the same tailnet can speak the identical `atc-protocol` wire protocol to each `atcd` daemon without an intermediate translation service.
3. **PR (Pull Request) and issue views for GitHub and self-hosted Forgejo**: Workspace records store standard Git repository metadata (repository root, worktree path, current branch, and remote origin URLs) without hardcoding GitHub-specific identifiers, allowing future REST (Representational State Transfer) API (Application Programming Interface) clients for both GitHub and self-hosted Forgejo to attach cleanly.
4. **Git worktree creation from open workspaces**: Creating new Git worktrees directly from an open workspace action is deferred from version `1`; workspace records retain standard Git working-tree metadata so a `CreateGitWorktree` RPC can be added later without schema changes.

## 2. Repository Structure, Crate Boundaries, and Engineering Rules

### 2.1 Crate Responsibilities and Dependency DAG

The repository is a three-crate Cargo workspace (`edition = "2024"`, `resolver = "3"`).

- **`crates/protocol` (`atc-protocol` library crate)**:
  - Zero filesystem, SQLite, process, PTY, network socket, async runtime, or GPUI dependencies.
  - Defines all validated domain newtypes (`MachineName`, `WorkspaceId`, `TabId`, `SeqNo`, `Sha256Digest`, `HomeSubPath`, `RelFilePath`), RPC request/response/event enums, ACP conversation projection structs, pure length-prefixed byte-slice framing encoders/decoders, and the pure deterministic snapshot reducer `apply_event(&mut DaemonSnapshot, &DaemonEvent) -> Result<(), ProtocolError>`.
- **`crates/atcd` (`atcd` binary crate)**:
  - Depends on `atc-protocol` plus headless Unix/storage libraries (`rusqlite` with bundled SQLite, `rustix` or `nix`, `notify`, `gix` or `git` CLI subprocesses, `serde`, `serde_json`, `agent-client-protocol-schema`, `sha2`).
  - Must **never** depend on `gpui` or any graphics/windowing C library (`wayland`, `libx11`, `vulkan-loader`, `fontconfig`, `freetype`, `gtk3`), _assuming headless Linux server Nix closures must remain lightweight and independent of GUI system libraries_.
  - Implements three CLI (Command-Line Interface) modes inside one binary:
    - `atcd serve` (default coordinator daemon),
    - `atcd pty-holder` (internal detached per-terminal PTY holder process),
    - `atcd acp-holder` (internal detached per-agent ACP stdio holder process).
- **`crates/atc` (`atc` binary crate)**:
  - Depends on `atc-protocol`, `gpui`, `gpui_platform` (with `font-kit`, `runtime_shaders`, `wayland`, `x11`), `alacritty_terminal`, `ropey`, `tree-sitter` (optional syntax highlighting), `pulldown-cmark`, and `imara-diff` (or `similar`).
  - Never depends on `atcd` or `rusqlite`. Even when connecting to an `atcd` daemon running on the same physical computer, `atc` communicates strictly over `atcd`'s local Unix domain socket (or configured Tailnet endpoint) using `atc-protocol`.

The dependency graph of the three crates forms a strict two-level DAG (Directed Acyclic Graph):

```mermaid
flowchart TD
  atc["atc (crates/atc: GPUI Desktop Client Binary)"] --> protocol["atc-protocol (crates/protocol: Shared Wire Types & Pure Logic)"]
  atcd["atcd (crates/atcd: Headless Session Daemon Binary)"] --> protocol
```

### 2.2 Rust and Testing Conventions

1. **Minimal dependency features**: Every third-party dependency in `Cargo.toml` must set `default-features = false` wherever practical, enabling solely the feature flags required by ATC.
2. **Weakest parameter types**: Functions must accept the least restrictive borrowed type that suffices (`&str` over `&String`, `&[T]` over `&Vec<T>`, `Option<&T>` over `&Option<T>`).
3. **Validated zero-cost newtypes**: Identifiers and constrained values must use distinct newtype structs rather than type aliases (`WorkspaceId`, `TabId`, `SeqNo`, backed internally by UUID (Universally Unique Identifier) or integer primitives). Where a validity invariant exists (for example, `HomeSubPath` representing a `$HOME`-relative workspace path suffix after `~/` that forbids leading `/`, `..` parent-directory traversal, and zero-valued bytes, or `RelFilePath` forbidding `..` parent-directory traversal, empty paths, and leading `/`), the inner field must remain private, construction must go through a fallible constructor (`try_new`), and `serde::Deserialize` must enforce the identical invariant upon deserialization.
4. **Pure business logic and spec-driven unit tests**: Snapshot transitions, path validation, diff hunk parsing, `RingLog` segment selection, and optimistic-concurrency digest checks must be written as pure functions operating on plain values without database, file, or socket I/O (Input/Output), tested with unit tests derived directly from this specification.
5. **Error discipline**: Production code must not call `.unwrap()` or `.expect()`. Errors must use typed `thiserror` enums preserving error causes. Temporary scaffolding must carry `FIXME` (short-lived) or `TODO` (longer-lived) comments.
6. **Tooling and CI (Continuous Integration)**: Shared configurations (`.editorconfig`, `.gitignore`, `.markdownlint-cli2.yaml`, `.yamlfmt.yaml`, `.yamllint.yaml`, `clippy.toml`, `justfile`, nightly `rustfmt.toml`, `tombi.toml`) come from `github:larry0x/tools` via `nix run .#sync-tools`. Every commit must pass `just ci` (`nixfmt`, `statix`, `deadnix`, `nixf-tidy`, `nix flake check --all-systems`, nightly `cargo fmt --check`, `cargo clippy --no-default-features` and `--all-features` with `-D warnings`, `cargo test`, `tombi`, `yamlfmt`, `yamllint`, `actionlint`, and `markdownlint-cli2`).

## 3. Process Topology, Persistence, and Session Lifecycle

### 3.1 Multi-Machine Tailnet Topology

```mermaid
flowchart LR
  subgraph ClientMachine["Workstation (macOS or Linux)"]
    ATC["atc (GPUI Frontend)"]
    LocalSock["$XDG_STATE_HOME/atc/daemon/atcd.sock"]
    LocalDaemon["atcd serve (Local Daemon)"]
    ATC -- "Unix Socket or Tailnet TCP" --> LocalSock
    LocalSock --> LocalDaemon
  end

  subgraph RemoteMachineA["Tailnet Machine A (Linux or macOS)"]
    DaemonA["atcd serve (100.x.y.z:port)"]
    PtyA["atcd pty-holder (1 per Terminal Tab)"]
    AcpA["atcd acp-holder (1 per Agent Tab)"]
    HarnessA["agy acp | opencode acp"]
    ShellA["Login Shell ($SHELL -l)"]
    DaemonA <--> PtyA
    PtyA <--> ShellA
    DaemonA <--> AcpA
    AcpA <--> HarnessA
  end

  ATC -- "Tailnet TCP (100.64.0.0/10 or fd7a:115c:a1e0::/48)" --> DaemonA
```

Each machine where workspaces reside runs one `atcd serve` user service. Each `atc` desktop client connects concurrently to its own configured list of daemon endpoints (local Unix domain socket and/or remote Tailnet TCP addresses). Daemons do not communicate with one another and do not gossip a shared device list.

### 3.2 Detached Holders and Same-Boot Crash Isolation

To ensure that restarting, upgrading (`systemctl --user restart atcd` or `launchctl kickstart -k`), or crashing `atcd serve` within the **same OS boot** does not terminate active terminal shells or mid-turn coding agents, `atcd serve` delegates live child-process ownership to lightweight detached holder processes created in their own POSIX session (`setsid()`):

1. **`atcd pty-holder` (one detached process per open Terminal tab)**:
   - Allocates a POSIX pseudo-terminal pair via `openpty(3)`:
     - Attaches the subsidiary file descriptor of the PTY to the user's login shell (`$SHELL -l`, falling back to the user's `passwd` shell, then `/bin/sh`) started with current working directory set to the workspace's immutable folder.
     - Retains the controller file descriptor of the PTY inside `atcd pty-holder`.
   - Listens on a private `0600` Unix domain socket `$XDG_STATE_HOME/atc/daemon/holders/<tab_id>.sock`.
   - Continuously drains raw bytes from the controller file descriptor of the PTY, appends them to the tab's two-segment disk scrollback circular log (`scrollback/<tab_id>/{a.log,b.log}`), scans lightweight OSC (Operating System Command) title sequences (`OSC 0` / `OSC 2`), and forwards live output chunks to `atcd serve` whenever `atcd serve` is connected.
   - Continues running and logging output to the circular disk scrollback even while `atcd serve` is disconnected or restarting, _assuming `atcd pty-holder` itself does not receive `SIGKILL` and the OS does not reboot_.
2. **`atcd acp-holder` (one detached process per open Agent tab)**:
   - Spawns the selected ACP harness executable (`agy acp` or `opencode acp`) in the workspace's immutable folder with piped standard input and standard output (`stdin`/`stdout`) and stderr captured to a bounded diagnostic ring buffer.
   - Listens on `$XDG_STATE_HOME/atc/daemon/holders/<tab_id>.sock`.
   - Maintains the open tab's in-memory structured conversation event log and current ACP `sessionId` for the lifetime of that open tab, so `atcd serve` can disconnect, restart, and reattach mid-turn without dropping the harness's stdio pipes, _assuming `atcd acp-holder` itself remains alive within the same OS boot_.

### 3.3 Disk Scrollback Circular Log (`RingLog`)

For each open Terminal tab, `atcd pty-holder` persists raw PTY output bytes in `$XDG_STATE_HOME/atc/daemon/scrollback/<tab_id>/` using at most two segment files, `a.log` and `b.log`:

- Let $S_{\text{seg}} = 4{,}194{,}304$ denote the maximum payload capacity in bytes of a single segment file (`4` mebibytes), and let $H_{\text{seg}} = 24$ denote the fixed header size in bytes of each segment file.
- Each segment header encodes:
  - Bytes `0..8`: ASCII (American Standard Code for Information Interchange) magic `ATCRING1`.
  - Bytes `8..16`: unsigned `64`-bit little-endian monotonic generation number $g \in \mathbb{N}$.
  - Bytes `16..24`: unsigned `64`-bit little-endian stream byte offset $o_{\text{base}} \in \mathbb{N}$ of the first payload byte in that segment.
- Output appends to the active segment until its payload byte length reaches $S_{\text{seg}}$, at which point output rotates to the other segment (truncating the target segment to $H_{\text{seg}}$ bytes and writing generation $g + 1$).
- Let $B_{\text{tab}} \in \mathbb{N}$ denote total scrollback disk bytes consumed by one open Terminal tab, let $B_{\text{emitted}} \in \mathbb{N}$ denote total cumulative PTY output bytes emitted by that tab since creation, and let $B_{\text{retained}} \in \mathbb{N}$ denote total historical payload bytes currently retained on disk for that tab. Because at most two segments exist on disk, $B_{\text{tab}} \le 2 (S_{\text{seg}} + H_{\text{seg}}) = 8{,}388{,}656$ bytes always holds, and for $B_{\text{emitted}} \ge S_{\text{seg}}$, $S_{\text{seg}} \le B_{\text{retained}} \le 2 S_{\text{seg}}$ holds, _assuming underlying filesystem writes succeed_.
- **Replay sanitization**: Before `atcd` sends historical scrollback bytes to an attaching `atc` client's `alacritty_terminal` emulator, a pure sanitizer strips terminal query sequences that would otherwise trigger spurious client responses (Device Attributes `DA1`/`DA2`, Cursor Position Report `CPR` `\x1b[6n`, and `OSC 10`/`11` color queries). If the live program is no longer executing, the sanitizer appends an alternate-screen exit and SGR (Select Graphic Rendition) attribute reset (`\x1b[?1049l\x1b[0m`).

### 3.4 Exact Lifecycle Semantics

Let $b_{\text{curr}}$ denote the OS boot identifier read at `atcd serve` startup:

- On macOS (`aarch64-darwin`): `kern.bootsessionuuid` via `sysctl`.
- On Linux (`aarch64-linux`, `x86_64-linux`): `/proc/sys/kernel/random/boot_id`.

Let $b_{\text{stored}}$ denote the boot identifier most recently recorded in `atcd`'s SQLite `meta` table, let $n_{\text{workspaces}} \in \mathbb{N}$ denote the total count of open workspaces across all configured machines, and for any workspace $W$, let $n_{\text{tabs}}(W) \in \mathbb{N}$ denote the total count of open tabs (Terminal tabs plus Agent tabs) belonging to $W$.

| Lifecycle Event | Condition | Required System Behavior |
| --- | --- | --- |
| **Client GUI quit or network disconnect** | `atc` closes its window or TCP stream drops | `atcd`, all workspaces, all `pty-holder` processes, and all `acp-holder` processes continue executing unmodified. Reopening `atc` reconnects and restores live panels for all workspaces and open tabs. |
| **Same-boot `atcd` daemon restart** | $b_{\text{curr}} = b_{\text{stored}}$ | `atcd` loads workspaces and open tab rows from SQLite, connects to each surviving `holders/<tab_id>.sock` with zero disruption to active shells or agent turns, and prunes any tab row whose holder socket is unreachable and holder process has exited. |
| **OS reboot** | $b_{\text{curr}} \ne b_{\text{stored}}$ (or `meta.boot_id` absent) | `atcd` deletes all prior-boot tab rows from SQLite, removes all stale files under `holders/` and `scrollback/`, updates $b_{\text{stored}}$ to equal $b_{\text{curr}}$, and **restores every persisted workspace as an empty workspace with $n_{\text{tabs}}(W) = 0$**, preserving each workspace's `WorkspaceId`, immutable `path`, and sort order. |
| **Workspace creation** | User requests `$HOME`-relative folder subpath $S$ (`~/S`) on machine $M$ | Workspaces may reside solely inside the daemon user's `$HOME` directory on machine $M$. Let $H_{\text{canon}}$ denote the canonical directory path of `$HOME` on machine $M$, and let $P$ denote `$HOME` joined with $S$. If $P$ does not yet exist on machine $M$, `atcd` creates $P$ and any missing ancestor directories (`create_dir_all`), failing if $P$ or any ancestor is a non-directory file. Let $P_{\text{canon}}$ denote the resolved canonical directory path of $P$ on machine $M$; if $P_{\text{canon}}$ lies outside $H_{\text{canon}}$, `atcd` rejects the request with `RpcErrorCode::InvalidPath`. If an open workspace on machine $M$ already has canonical path $P_{\text{canon}}$, `atcd` rejects the request with `RpcErrorCode::WorkspaceAlreadyOpen`. Otherwise, `atcd` inserts a workspace $W$ bound immutably to $P_{\text{canon}}$ with $n_{\text{tabs}}(W) = 0$ and broadcasts `WorkspaceUpserted`. Having $n_{\text{workspaces}} = 0$ is a valid steady condition; closing the final workspace never auto-creates a default workspace. |
| **Terminal tab close (`×`)** | User closes Terminal tab $T$ | `atcd` instructs `pty-holder` to close the controller PTY descriptor and send `SIGHUP` (followed by `SIGTERM`/`SIGKILL` after a grace timeout of `2` seconds if needed) to the child process group, deletes `holders/<tab_id>.sock` and `scrollback/<tab_id>/`, removes $T$ from SQLite, and broadcasts `TabClosed`. |
| **Agent tab close (`×`)** | User closes Agent tab $A$ | `atcd` instructs `acp-holder` to cancel any in-flight turn, close stdio pipes, and terminate the harness subprocess, deletes `holders/<tab_id>.sock`, removes $A$ from SQLite, and broadcasts `TabClosed`. Long-term conversation files managed by the harness itself on disk are left untouched. |
| **Workspace close** | User or RPC caller requests `CloseWorkspace` on workspace $W$ | Allowed **if and only if** $n_{\text{tabs}}(W) = 0$. When $n_{\text{tabs}}(W) > 0$, `atcd` rejects `CloseWorkspace` with `RpcErrorCode::WorkspaceHasOpenTabs` and `atc` disables the close action. When $n_{\text{tabs}}(W) = 0$, `atcd` removes $W$ from SQLite without modifying any files inside $W$'s directory on disk, and broadcasts `WorkspaceRemoved`. |

## 4. Configuration and Filesystem Paths

### 4.1 XDG Directory Resolution

Both macOS and Linux use identical XDG directory lookup rules (never `~/Library/Application Support`), _assuming `$HOME` is set in the user environment_:

- **Configuration root**: `$XDG_CONFIG_HOME/atc` if `$XDG_CONFIG_HOME` is non-empty and absolute; otherwise `$HOME/.config/atc`.
- **State root**: `$XDG_STATE_HOME/atc` if `$XDG_STATE_HOME` is non-empty and absolute; otherwise `$HOME/.local/state/atc` (created with mode `0700`).

(`$XDG_RUNTIME_DIR` is intentionally not required because macOS does not define `$XDG_RUNTIME_DIR` by default; placing sockets under the mode-`0700` `$XDG_STATE_HOME/atc/daemon/` directory provides one uniform, collision-free path contract across `aarch64-darwin`, `aarch64-linux`, and `x86_64-linux`.)

### 4.2 Declarative Read-Only Configuration

Neither `atc` nor `atcd` ever writes to `$XDG_CONFIG_HOME/atc/`. Missing configuration files fall back to deterministic compiled defaults.

#### 4.2.1 Daemon Configuration (`$XDG_CONFIG_HOME/atc/atcd.toml`)

```toml
# Optional human-readable label reported in ServerHello; defaults to OS hostname.
machine_name = "host-alpha"

[listen]
# Local Unix domain socket (mode 0600). Always enabled unless set to false.
unix_socket = true
# Optional TCP bind address(es) and port. Every IP must belong either to
# Tailscale IPv4 (100.64.0.0/10), Tailscale IPv6 (fd7a:115c:a1e0::/48), or
# loopback (127.0.0.0/8, ::1). Binding 0.0.0.0, ::, or LAN/public IPs is
# rejected at startup. Alternatively, `interface = "tailscale0"` resolves all
# Tailscale addresses assigned to that interface at startup.
interface = "tailscale0"
port      = 7640

[harnesses]
# Optional executable paths or binary names resolved against atcd's PATH.
# Omitting a key marks that harness as unconfigured on this daemon host (it is
# omitted from `configured_harnesses` in `DaemonSnapshot` and rejected by
# `CreateAgentTab` with `RpcErrorCode::HarnessNotConfigured`).
agy      = "agy"
opencode = "opencode"
```

#### 4.2.2 Client Configuration (`$XDG_CONFIG_HOME/atc/atc.toml`)

```toml
[appearance]
# "light", "dark", or "system"
theme     = "light"
ui_font   = "Inter"
mono_font = "JetBrains Mono"

# Ordered list of daemon machines displayed as machine subtitles in the
# left-hand sidebar `spaces` section. If omitted, defaults to a single local
# entry connecting to `$XDG_STATE_HOME/atc/daemon/atcd.sock`.
[[machines]]
name     = "workstation"
endpoint = "unix:///Users/alice/.local/state/atc/daemon/atcd.sock"

[[machines]]
name     = "host-alpha"
endpoint = "tcp://100.64.0.12:7640"

[[machines]]
name     = "host-beta"
endpoint = "tcp://host-beta.tailnet-example.ts.net:7640"
```

### 4.3 Daemon SQLite Schema (`$XDG_STATE_HOME/atc/daemon/state.db`)

Opened with `PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA foreign_keys = ON;` and schema versioned via `PRAGMA user_version`:

- `meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)`:
  - `boot_id`: string representation of $b_{\text{stored}}$.
- `workspaces (id TEXT PRIMARY KEY, path TEXT NOT NULL UNIQUE, sort_order INTEGER NOT NULL, created_at_utc TEXT NOT NULL)`:
  - `path` is immutable after `INSERT` (an `UPDATE` trigger or application invariant forbids changing `path`).
- `tabs (id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE RESTRICT, kind TEXT NOT NULL CHECK (kind IN ('terminal', 'agent')), title TEXT NOT NULL, harness TEXT CHECK (kind = 'terminal' OR harness IN ('agy', 'opencode')), acp_session_id TEXT, holder_pid INTEGER, sort_order INTEGER NOT NULL, created_at_utc TEXT NOT NULL)`:
  - Notice `ON DELETE RESTRICT`: SQLite itself enforces at the foreign-key layer that a row in `workspaces` cannot be deleted while any row in `tabs` references it!

## 5. Network Security and Wire Protocol (`atc-protocol`)

### 5.1 Transport Security Boundary

1. **Unix domain socket (`atcd.sock`)**: Parent directory created with mode `0700`; socket bound with mode `0600`. Upon `accept()`, `atcd` verifies peer credentials (`LOCAL_PEERCRED` / `getpeereid` on macOS, `SO_PEERCRED` on Linux) and closes the connection immediately if the peer effective UID (User Identifier) does not equal `geteuid()` of `atcd`.
2. **Tailnet TCP listener**: At startup, `atcd` validates every resolved bind IP (Internet Protocol) address:
   - Allowed: IPv4 (Internet Protocol version 4) inside `100.64.0.0/10` (Tailscale CGNAT (Carrier-Grade Network Address Translation) range) or `127.0.0.0/8`, and IPv6 (Internet Protocol version 6) inside `fd7a:115c:a1e0::/48` (Tailscale ULA (Unique Local Address) range) or `::1`.
   - Rejected with fatal startup error: unspecified wildcard addresses (`0.0.0.0`, `::`) and any non-Tailscale LAN (Local Area Network) or public address.
   - Upon `accept()`, `atcd` also verifies that the remote peer IP belongs to the allowed ranges above. Version `1` delegates peer authentication and transport encryption to Tailscale's WireGuard layer and Tailscale ACLs, _assuming untrusted users do not have Tailscale ACL access to port `7640` on the daemon machine_.

### 5.2 Multiplexed Frame Format

Each client-to-daemon connection carries one bidirectional byte stream divided into length-prefixed frames:

```text
+---------------------------------------+----------------+-------------------------+
| Payload Length L (4 bytes big-endian) | Kind (1 byte)  | Payload (L bytes)       |
+---------------------------------------+----------------+-------------------------+
```

- Let $L \in \mathbb{N}$ denote the payload byte count (excluding the `4`-byte big-endian length header and `1`-byte kind tag), and let $L_{\text{max}} = 16{,}777{,}216$ (`16` mebibytes). Any frame header declaring $L > L_{\text{max}}$ causes immediate connection termination with a protocol violation error.
- **Frame `Kind` tags**:
  - `0x01` — **JSON Control / Event Frame**: UTF-8 JSON encoding of `ClientControl` (from client to daemon) or `ServerControl` (from daemon to client).
  - `0x02` — **Terminal Binary Output Frame** (from daemon to client): `16`-byte binary `TabId` UUID + `8`-byte big-endian stream offset + raw PTY output bytes.
  - `0x03` — **Terminal Binary Input Frame** (from client to daemon): `16`-byte binary `TabId` UUID + raw PTY input bytes.
  - `0x04` — **Terminal Flow-Control Ack** (from client to daemon): `16`-byte binary `TabId` UUID + `8`-byte big-endian consumed byte offset (allowing bounded windowing so high-volume terminal output never starves `0x01` JSON control frames).

### 5.3 State Synchronization and Ordering Contract

- `atcd` maintains a single per-daemon monotonically increasing `64`-bit event sequence counter $s \in \mathbb{N}$.
- After `ClientControl::Hello { protocol_version: 1, auth_token: None }` and `ServerControl::Hello { protocol_version: 1, machine_name, boot_id }`, the client issues `RequestOp::GetSnapshot`.
- `DaemonSnapshot` carries `configured_harnesses: Vec<HarnessKind>` (the subset of `[Agy, Opencode]` configured under `[harnesses]` in `atcd.toml`) together with the ordered lists of open `WorkspaceRecord` and `TabRecord` items on that daemon. Because every workspace path is constrained under `~/` (`$HOME` on the daemon host), clients display and input paths directly under the immutable `~/` prefix without querying the daemon's absolute home-directory path string.
- Let $s_0 \in \mathbb{N}$ denote the snapshot sequence number returned in `ResponseBody::Snapshot { seq: s_0, snapshot: DaemonSnapshot }`. `atcd` streams every subsequent mutation after that snapshot as `ServerControl::Event { seq, event }` with strictly consecutive sequence numbers $s_0 + 1, s_0 + 2, \dots$ and zero gaps.
- Let $s_{\text{local}} \in \mathbb{N}$ denote the latest sequence number applied by the client for a given daemon connection, and let $s_{\text{recv}} \in \mathbb{N}$ denote the sequence number of the next incoming `ServerControl::Event`. Both `atcd` (when updating its authoritative in-memory projection) and `atc` (when updating that machine's remote replica) apply `atc_protocol::apply_event(&mut snapshot, &event)`. Whenever $s_{\text{recv}} \ne s_{\text{local}} + 1$, or after reconnecting following a transport drop, `atc` re-issues `GetSnapshot` to resynchronize cleanly.

### 5.4 Complete RPC Operation Catalog

#### 5.4.1 Workspace and Directory Operations

| Request `Op` | Parameters | Validation & Behavior | Response / Emitted Event |
| --- | --- | --- | --- |
| `MatchWorkspacePaths` | `{ sub_prefix: String }` | Accepts the path suffix after the non-deletable `~/` prefix (forbidding leading `/`, `..` traversal components, and zero-valued bytes; invalid inputs fail with `RpcErrorCode::InvalidPath`). Evaluates wildcard folder completion for `~/<sub_prefix>*` underneath the daemon user's `$HOME` directory (verifying resolved canonical paths stay within canonical `$HOME` $H_{\text{canon}}$): (1) classifies the normalized exact path `~/<sub_prefix>` into `ExactPathStatus` (`AlreadyOpened` when an open workspace on this daemon binds the same canonical directory path; `ExistingDirectory` when the target exists under $H_{\text{canon}}$ as an unopened directory; `NewFolder` when the target does not yet exist on disk and no existing ancestor is a non-directory file; `NotADirectory` when the target or an existing ancestor is a non-directory file), and (2) splits `sub_prefix` into `(search_dir, name_prefix)` (`($HOME/<sub_prefix>, "")` when `sub_prefix` is empty or ends with `/`, otherwise `(parent($HOME/<sub_prefix>), file_name(sub_prefix))`) and enumerates all existing child directories in `search_dir` whose names start with `name_prefix` (sorted lexicographically, marking each entry with `already_opened: bool` and omitting any entry identical to normalized `sub_prefix`). | `WorkspacePathMatches { normalized_sub_path: HomeSubPath, exact_status: ExactPathStatus, matches: Vec<MatchedDirEntry> }` |
| `CreateWorkspace` | `{ sub_path: HomeSubPath }` | Joins `sub_path` onto the daemon user's `$HOME` directory. If the target directory does not yet exist on disk, creates it and any missing parent directories (`create_dir_all`); fails with `RpcErrorCode::NotADirectory` if the target or an ancestor exists as a non-directory file, or `RpcErrorCode::PermissionDenied` / `RpcErrorCode::IoError` on OS failure. Canonicalizes symlinks to $P_{\text{canon}}$ and rejects with `RpcErrorCode::InvalidPath` if $P_{\text{canon}}$ lies outside canonical `$HOME` $H_{\text{canon}}$. If a workspace with canonical path $P_{\text{canon}}$ is already open on this daemon, rejects with `RpcErrorCode::WorkspaceAlreadyOpen`; otherwise inserts a new workspace with $n_{\text{tabs}} = 0$ (recording its `HomeSubPath` for `~/...` display alongside $P_{\text{canon}}$). | `WorkspaceRecord` + `Event::WorkspaceUpserted` |
| `CloseWorkspace` | `{ workspace_id: WorkspaceId }` | Inspects $n_{\text{tabs}}(W)$. If $n_{\text{tabs}}(W) > 0$, fails with `RpcErrorCode::WorkspaceHasOpenTabs` (carrying `open_tabs`). If $n_{\text{tabs}}(W) = 0$, deletes the workspace record and stops its filesystem watcher. | `Ack` + `Event::WorkspaceRemoved` |
| `ReorderWorkspaces` | `{ ordered_ids: Vec<WorkspaceId> }` | Updates `sort_order` across all workspaces on this daemon. | `Ack` + `Event::WorkspacesReordered` |

Each `WorkspaceRecord` includes `git_summary: Option<WorkspaceGitSummary>` (`None` when the workspace directory is not inside a Git working tree), containing `head_branch: Option<String>`, `ahead_of_default: Option<u32>`, and `behind_default: Option<u32>`:

- Let $R_{\text{base}}$ denote the first existing local Git reference resolved offline in priority order: (1) the symbolic target of `refs/remotes/origin/HEAD`, (2) `refs/remotes/origin/main`, (3) `refs/remotes/origin/master`, (4) `refs/heads/main`, and (5) `refs/heads/master`.
- When $R_{\text{base}}$ exists, let $n_{\text{ahead}} \in \mathbb{N}$ denote the count of commits reachable from `HEAD` and not reachable from $R_{\text{base}}$, and let $n_{\text{behind}} \in \mathbb{N}$ denote the count of commits reachable from $R_{\text{base}}$ and not reachable from `HEAD` (`git rev-list --left-right --count <R_base>...HEAD`). `atcd` evaluates $(n_{\text{ahead}}, n_{\text{behind}})$ strictly from local `.git/` metadata without invoking network `git fetch`, _assuming local remote-tracking references are updated whenever the user or an agent runs `git fetch`, `git pull`, or `git push`_.

#### 5.4.2 Terminal Tab Operations

| Request `Op` | Parameters | Validation & Behavior | Response / Emitted Event |
| --- | --- | --- | --- |
| `CreateTerminalTab` | `{ workspace_id, cols: u16, rows: u16, pixel_w: u16, pixel_h: u16 }` | Spawns a detached `atcd pty-holder` in the workspace's immutable `path`, sets initial `TIOCGWINSZ` (character and pixel dimensions), records the tab in SQLite, and attaches the requesting client stream. | `TabRecord` + `Event::TabUpserted` |
| `AttachTerminalTab` | `{ tab_id }` | Sends sanitized historical bytes from `RingLog` as `0x02` frames followed by live PTY output frames. Multiple clients may attach concurrently. | `TerminalAttached { ring_offset }` |
| `DetachTerminalTab` | `{ tab_id }` | Stops streaming `0x02` frames for `tab_id` to this client connection while keeping `pty-holder` alive. | `Ack` |
| `ResizeTerminalTab` | `{ tab_id, cols, rows, pixel_w, pixel_h }` | Updates `TIOCGWINSZ` on the PTY (`SIGWINCH` delivered by kernel to foreground process group). | `Ack` |
| `CloseTerminalTab` | `{ tab_id }` | Terminates `pty-holder` and child process group, deletes scrollback files and SQLite row. | `Ack` + `Event::TabRemoved` |

#### 5.4.3 Agent (ACP) Tab Operations

| Request `Op` | Parameters | Validation & Behavior | Response / Emitted Event |
| --- | --- | --- | --- |
| `ListHarnesses` | `{}` | Inspects the optional `[harnesses]` entries configured in `atcd.toml` (`agy` and `opencode`) and returns configured status, executable resolution, and version strings. | `Vec<HarnessAvailability>` |
| `ListRecentSessions` | `{ workspace_id, harness: HarnessKind }` | Queries recent harness-persisted sessions associated with the workspace's immutable `path` (see Section `6.3`). Used to populate the restore list in a newly opened Agent tab. | `Vec<RecentHarnessSession>` |
| `CreateAgentTab` | `{ workspace_id, harness: HarnessKind, resume_session_id: Option<String> }` | Rejects with `RpcErrorCode::HarnessNotConfigured` if `harness` is not configured under `[harnesses]` in `atcd.toml`, or `RpcErrorCode::HarnessSpawnFailed` if the executable cannot be spawned. Otherwise spawns `atcd acp-holder` for `harness` in the workspace's `path`, runs ACP `initialize` followed by `session/new` (if `resume_session_id` is `None`) or `session/load` (if `Some`), and records the open tab. | `TabRecord` + `Event::TabUpserted` |
| `GetAgentTabState` | `{ tab_id }` | Returns the currently open Agent tab's buffered structured transcript entries, available ACP modes/models/config options, pending permission request (if any), and activity status (`Idle`, `Working`, `Done`, `NeedsInput`). | `AgentTabSnapshot` |
| `SendAgentPrompt` | `{ tab_id, blocks: Vec<PromptBlock> }` | Forwards `blocks` (text and optional image/resource blocks) **100% verbatim** as an ACP `session/prompt` request. Rejects if another prompt turn is currently active on `tab_id`. | `Ack` + streamed `Event::AgentUpdated` |
| `CancelAgentTurn` | `{ tab_id }` | Sends ACP `session/cancel` notification for the active `sessionId`. | `Ack` + `Event::AgentUpdated` |
| `RespondPermission` | `{ tab_id, request_id: String, option_id: String }` | Answers an open ACP `session/request_permission` request from the harness (first valid response wins across concurrent clients). | `Ack` + `Event::AgentUpdated` |
| `SetAgentOption` | `{ tab_id, change: AgentConfigChange }` | Invokes ACP `session/set_mode`, `session/set_model`, or `session/set_config_option` on the harness. | `Ack` + `Event::AgentUpdated` |
| `CloseAgentTab` | `{ tab_id }` | Cancels active turn if any, terminates `acp-holder` and harness subprocess, removes open tab record (leaving harness-saved transcripts intact). | `Ack` + `Event::TabRemoved` |

#### 5.4.4 Workspace Code Editor and Git Diff Operations

Let $F_{\text{max}} = 8{,}388{,}608$ (`8` mebibytes) denote the maximum file byte length opened as an editable UTF-8 buffer in the code editor, and for any target file on disk let $\ell \in \mathbb{N}$ denote its byte length. All `RelFilePath` inputs are resolved strictly underneath the workspace's canonical directory (verifying `canonical_parent.starts_with(&workspace_canonical_path)` and refusing symlinks escaping the workspace root unless explicitly inside the repository).

| Request `Op` | Parameters | Validation & Behavior | Response / Emitted Event |
| --- | --- | --- | --- |
| `ReadWorkspaceTree` | `{ workspace_id }` | Walks the workspace's immutable folder, omitting `.git/` and marking every file and directory matched by `.gitignore` / `.git/info/exclude` / global gitignore with `is_gitignored: true` (never hiding gitignored entries). | `WorkspaceTree { entries: Vec<TreeEntry> }` |
| `ReadFile` | `{ workspace_id, rel_path: RelFilePath }` | Reads file at `rel_path`. If $\ell > F_{\text{max}}$ or bytes are invalid UTF-8, returns `FileReadResult::NonEditable { reason, byte_len }`; otherwise computes `sha256` over the exact file bytes and returns UTF-8 text + `sha256`. | `FileReadResult::Utf8 { content: String, sha256: Sha256Digest }` |
| `WriteFile` | `{ workspace_id, rel_path: RelFilePath, content: String, expected_sha256: Sha256Digest }` | Atomically verifies the current on-disk file's SHA-256 (Secure Hash Algorithm `256`-bit) digest equals `expected_sha256` before replacing via temporary file + `rename(2)` (preserving file mode bits). **If current on-disk SHA-256 differs from `expected_sha256` (e.g., an agent modified the file), refuses the write without touching disk** and returns `WriteFileResult::Conflict { current_sha256 }`. | `WriteFileResult::Saved { new_sha256 }` or `WriteFileResult::Conflict { current_sha256 }` |
| `ReadGitChanges` | `{ workspace_id }` | If workspace folder is not inside a Git working tree, returns `is_git_repo: false`. Otherwise computes two independent lists matching VS Code (Visual Studio Code) Source Control semantics: (1) **`staged`**: index vs. `HEAD` (`A`, `M`, `D`, `R`), and (2) **`unstaged`**: working tree vs. index (`M`, `D`) plus non-ignored untracked files (`A`/`U`). | `GitChanges { is_git_repo: bool, head_branch: Option<String>, staged: Vec<GitChangeEntry>, unstaged: Vec<GitChangeEntry> }` |
| `ReadGitDiff` | `{ workspace_id, section: DiffSection, rel_path: RelFilePath }` | For `DiffSection::Staged`: computes unified diff between `HEAD` blob and Git index blob for `rel_path`. For `DiffSection::Unstaged`: computes unified diff between Git index blob (or empty blob for untracked files) and current working-tree file on disk for `rel_path`. | `FileDiff { old_label, new_label, is_binary, hunks: Vec<DiffHunk> }` |

Whenever `atcd`'s `notify` filesystem watcher observes a file creation, modification, deletion, or `.git/index` / `.git/HEAD` / `.git/refs/` / `.git/packed-refs` mutation inside an open workspace, `atcd` coalesces bursts (debounced over `100` milliseconds), emits `Event::WorkspaceFilesChanged { workspace_id, changed_paths: Vec<RelFilePath>, git_changed: bool }`, and—whenever `git_summary` changes—emits `Event::WorkspaceUpserted`.

**Optimistic-concurrency conflict resolution flow**:

- When a client saves an edited buffer normally, it sends `WriteFile` with `expected_sha256` set to the `Sha256Digest` returned when the buffer was loaded or most recently saved.
- If `WriteFile` returns `WriteFileResult::Conflict { current_sha256 }` (or if `Event::WorkspaceFilesChanged` notifies the client that `rel_path` changed on disk while the local editor buffer has unsaved edits, verified via `ReadFile`), the file on disk remains untouched and the client surfaces a save-conflict state with an explicit overwrite action. Confirming overwrite re-issues `WriteFile` with `expected_sha256` set to `current_sha256` (so the overwrite succeeds against the conflicted disk revision while still aborting safely if a subsequent concurrent write modified the file again in the interim).

#### 5.4.5 Structured RPC Error Codes

Every failed `ClientControl::Request { id, op }` returns `ServerControl::Response { id, result: Err(RpcError { code, message }) }` with one of the following deterministic `RpcErrorCode` variants:

- `InvalidPath`: path string contains zero-valued bytes, uses leading `/` where a `$HOME`-relative or workspace-relative path is required, attempts `..` traversal, or resolves via symlinks outside canonical `$HOME` (for workspaces) or outside the canonical workspace root (for files).
- `NotADirectory`: target path (or one of its existing ancestor components) exists on disk as a non-directory file.
- `PermissionDenied`: OS kernel rejected filesystem or process access (`EACCES` / `EPERM`).
- `NotFound`: referenced `WorkspaceId`, `TabId`, or relative file path does not exist on this daemon.
- `WorkspaceAlreadyOpen`: an open workspace on this daemon already binds the requested canonical directory path.
- `WorkspaceHasOpenTabs`: `CloseWorkspace` was requested on a workspace $W$ while $n_{\text{tabs}}(W) > 0$.
- `HarnessNotConfigured`: `CreateAgentTab` or `ListRecentSessions` named a `HarnessKind` omitted from `[harnesses]` in `atcd.toml`.
- `HarnessSpawnFailed`: configured harness executable failed to start or exited before completing ACP `initialize`.
- `TurnAlreadyActive`: `SendAgentPrompt` was issued while another prompt turn is currently executing on the target Agent tab.
- `IoError`: unexpected filesystem, SQLite, or subprocess I/O failure not covered by a more specific code.

## 6. Pure ACP Harness Integration

### 6.1 Supported Harnesses and Command Lines

ATC supports two ACP coding-agent harnesses in version `1`:

| `HarnessKind` | Display Name | Subprocess `argv` | Notes |
| --- | --- | --- | --- |
| `Agy` | `Antigravity` | `["agy", "acp"]` | Native ACP server mode built into Antigravity CLI (`agy`). |
| `Opencode` | `OpenCode` | `["opencode", "acp"]` | Native ACP server mode built into OpenCode CLI (`opencode`). |

### 6.2 ACP Session Wire Flow

`atcd acp-holder` speaks newline-delimited JSON-RPC `2.0` over the harness child process's `stdin` and `stdout`, conforming to `agent-client-protocol-schema`:

1. **Initialization**:
   - Sends `initialize` with `{ protocolVersion: 1, clientCapabilities: {}, clientInfo: { name: "atc", version: "0.1.0" } }`.
   - Passing empty `clientCapabilities: {}` instructs the harness to perform all file reads, file edits, and shell tool executions directly on the daemon machine itself rather than delegating editor-buffer or terminal RPC callbacks to `atcd`.
2. **Session Start or Resume**:
   - Fresh tab (`resume_session_id == None`): sends `session/new` with `{ cwd: "<workspace_path>", mcpServers: [] }`.
   - Restored session (`resume_session_id == Some(id)`): sends `session/load` with `{ sessionId: id, cwd: "<workspace_path>", mcpServers: [] }`. While `session/load` executes, the harness streams prior conversation turns via `session/update` notifications, which `acp-holder` records into the tab's live transcript buffer before `session/load` returns.
   - Notice `mcpServers: []`: `atcd` injects zero ATC-proprietary MCP servers into the harness (the user's own global and repository-configured MCP servers inside each harness load normally).
3. **Prompt Submission (100% Verbatim)**:
   - Sends `session/prompt` with `{ sessionId, prompt: blocks }` containing the exact text (and optional user-attached image/file blocks) entered by the user—zero `<sheprd>` or XML (Extensible Markup Language) system wrappers, zero `::next` action-button prompt suffixes, and zero hidden instructions.
4. **Streaming Updates and Permission Requests**:
   - `session/update` notifications from the harness (assistant message text deltas, reasoning/thought deltas, tool call status/title/diff/output updates, and available mode/model/config option updates) reduce deterministically into `AgentTabSnapshot` entries and stream to attached `atc` clients as `Event::AgentUpdated`.
   - `session/request_permission` JSON-RPC requests from the harness hold their request ID open in `acp-holder`, surface an interactive approval card in the Agent tab (and mark the agent row in the left-hand sidebar as needing user input), and reply to the harness as soon as the user selects an option (`allow_once`, `allow_always`, `reject_once`, etc.).
5. **Cancellation**:
   - Clicking the Stop control sends `session/cancel` (`{ sessionId }`), transitioning the turn back to `Idle` once the harness returns from `session/prompt`.

### 6.3 Harness-Owned Transcripts and Recent-Transcript Restore

- ATC does not duplicate or archive transcripts after an Agent tab closes.
- When a user opens a new Agent tab (or before the first prompt is sent in an empty Agent tab), the tab presents:
  1. controls to start a fresh conversation with `Antigravity` or `OpenCode`, and
  2. a **Recent Transcripts** list for the workspace's immutable directory (`ListRecentSessions`), allowing one-click session restoration via ACP `session/load`.
- `ListRecentSessions` discovers candidate sessions for the workspace's canonical `path` first via ACP session-listing capabilities where advertised by the harness, falling back to read-only metadata discovery of each harness's local session directory on the daemon machine (extracting `session_id`, title/first prompt preview, and `updated_at_utc` without modifying harness files).

## 7. Implementation Roadmap

Implementation proceeds in small, reviewable pull requests against `main`, each passing `just ci`:

1. **Phase 1 — `atc-protocol` (`crates/protocol`)**: Validated newtypes (`WorkspaceId`, `TabId`, `HomeSubPath`, `RelFilePath`, `Sha256Digest`, `SeqNo`), wire framing codec (`0x01`–`0x04`), `DaemonSnapshot` and `apply_event` pure reducer, and exhaustive spec-driven unit tests.
2. **Phase 2 — `atcd` (`crates/atcd`) Core & Terminals**: XDG config/state loader, Tailscale IP bind validator + Unix socket `peercred` check, SQLite WAL (Write-Ahead Logging) persistence with `boot_id` empty-workspace reboot reset and `ON DELETE RESTRICT` workspace-close guard, detached `atcd pty-holder` + `RingLog` + replay sanitizer, and headless daemon-restart/reboot integration tests.
3. **Phase 3 — `atcd` (`crates/atcd`) Workspace Paths, Files, and Git Diffs**: `MatchWorkspacePaths` (`prefix*` folder completion), missing-folder auto-creation and duplicate rejection in `CreateWorkspace`, `ReadWorkspaceTree` (with `.gitignore` marking), `ReadFile` / `WriteFile` (atomic `expected_sha256` conflict detection and guarded overwrite), `ReadGitChanges` / `ReadGitDiff` (staged vs. `HEAD` and unstaged vs. index), and `notify` filesystem watcher events.
4. **Phase 4 — `atcd` (`crates/atcd`) Pure ACP Supervisor**: Detached `atcd acp-holder` for `agy acp` and `opencode acp`, verbatim `session/prompt`, `session/load`, `session/update` reducer, `session/request_permission` round-trip, `session/cancel`, and `ListRecentSessions`, tested against deterministic mock ACP stdio subprocesses.
5. **Phase 5 — `atc` (`crates/atc`) Design System & Client Bridge**: Compile-time design token and reusable GPUI component modules implementing the OpenPencil design document, `atc --catalog` window, and multi-machine background socket worker maintaining live `DaemonSnapshot` replicas per configured Tailnet machine.
6. **Phase 6 — `atc` (`crates/atc`) Main Window, Sidebar, Terminal Tabs, and Agent Chat Tabs**: Window shell, machine-grouped workspace sidebar, active agents list, `alacritty_terminal` GPU cell painter, and native ACP chat + recent-transcript restore surface per the OpenPencil design document.
7. **Phase 7 — `atc` (`crates/atc`) Workspace Code Editor and Git Diff Pane**: File tree, `ropey` UTF-8 editor with manual save and conflict protection, and staged/unstaged unified diff viewer per the OpenPencil design document.
8. **Phase 8 — Nix Packaging and Service Modules**: `packages.{atc,atcd}` derivations in `flake.nix` (including macOS `.app` bundle for `atc` and headless-clean closure check for `atcd`), plus NixOS (`systemd` user service), `nix-darwin` (`launchd` user agent), and `home-manager` declarative config generator modules.
