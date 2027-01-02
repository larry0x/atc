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
4. **Compile-time-enforced design system**: All UI (User Interface) panels in `atc` are written in pure Rust GPUI against a closed set of typography, spacing, corner-radius, and semantic color tokens inside `crates/atc/src/components/`. Feature modules cannot construct arbitrary pixel font sizes, arbitrary padding dimensions, or raw hexadecimal colors.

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
5. **Restoring prior harness-persisted sessions in Agent tabs**: Listing historical conversations from disk and resuming them via ACP `session/load` are deferred from version `1`; opening an Agent tab in version `1` always starts a new ACP session (`session/new`).
6. **Interactive user approval and rejection for ACP tool permissions**: Prompting the user to approve or reject ACP `session/request_permission` requests is deferred from version `1` (where permission requests are approved automatically without user intervention); `ActivityStatus::NeedsInput` remains reserved in `atc-protocol` so interactive permission prompts can be added later without wire-enum breakage.
7. **File and image attachments in the Agent chat composer**: Invoking the native OS file-selection dialog and rendering attached file or image previews inside the chat composer are deferred from version `1`; `SendAgentPrompt` accepts structured `Vec<PromptBlock>` payloads so binary/resource blocks can be populated later without changing the RPC signature.
8. **Interactive model and reasoning-effort selector pills in the Agent chat composer**: Exposing interactive ACP configuration pickers (`session/set_model`, `session/set_mode`, `session/set_config_option`) inside the chat composer is deferred from version `1`; the version-`1` chat composer displays solely the immutable harness badge (`Antigravity` or `OpenCode`).
9. **Animated list reordering transitions**: Smooth row-movement animations when workspaces or agents move to the top under `Most Recent` client-side sorting are deferred from version `1` (rows reorder instantaneously upon update).
10. **Automatic OS `"system"` theme tracking and external Ghostty theme file loading**: Version `1` ships three built-in Ghostty-aligned themes selectable in `$XDG_CONFIG_HOME/atc/config.toml` (`"light"` (`GitHub Light Default`), `"dimmed"` (`Noctis Lux`), and `"dark"` (`GitHub Dark Default`)); dynamic OS appearance tracking (`theme = "system"`) and custom external theme file parsing are deferred.
11. **Inline and display math rendering in Markdown**: LaTeX math typesetting inside Agent timeline Markdown messages is deferred from version `1`.
12. **Agent turn duration and token-usage summary metrics**: Reporting elapsed turn duration and input, output, and thinking token counts on the Agent timeline turn summary rule (`Worked ... · ... in · ... out · ... thinking`) is deferred from version `1`; version `1` renders a static `"Work completed"` hairline turn summary rule after each completed turn without extending `AgentUpdate::TurnFinished` or `AgentTabSnapshot`.

### 1.5 Known Flaws (To Be Addressed Later)

The following known limitations exist in the version-`1` design and are deferred rather than resolved up front:

1. **Unix domain socket `SUN_LEN` path-length ceiling under `$XDG_STATE_HOME/atc/daemon/`**: Unix domain socket `bind(2)` and `connect(2)` pass the socket path inline inside `struct sockaddr_un.sun_path`, whose fixed kernel ABI (Application Binary Interface) ceiling is `104` bytes on macOS (usable path length $\le 103$ bytes excluding the terminating zero byte) and `108` bytes on Linux (usable path length $\le 107$ bytes). Because Section `4.1` places both `atcd.sock` and `holders/<tab_id>.sock` under `$XDG_STATE_HOME/atc/daemon/` and `TabId` formats as a `36`-byte UUID (Universally Unique Identifier), letting $L_{\text{home}}$ denote the byte length of `$HOME` and $L_{\text{xdg}}$ denote the byte length of `$XDG_STATE_HOME` when set:
   - **Holder sockets** (`/.local/state/atc/daemon/holders/<36-byte-uuid>.sock`, `74` bytes after `$HOME`; `61` bytes after `$XDG_STATE_HOME`) fail to bind when $L_{\text{home}} \ge 30$ (a username of length $\ge 23$ under `/Users/<user>`) or $L_{\text{xdg}} \ge 43$ on macOS, and when $L_{\text{home}} \ge 34$ or $L_{\text{xdg}} \ge 47$ on Linux.
   - **The daemon socket** (`atcd.sock`, `34` bytes after `$HOME`; `21` bytes after `$XDG_STATE_HOME`) fails to bind when $L_{\text{home}} \ge 70$ or $L_{\text{xdg}} \ge 83$ on macOS, and when $L_{\text{home}} \ge 74$ or $L_{\text{xdg}} \ge 87$ on Linux.
   - **Mid-service failure mode**: Because `DaemonServer::bind` validates and binds solely `atcd.sock` at startup (and skips even that when `listen.unix_socket = false`), installations in the intermediate range ($30 \le L_{\text{home}} \le 69$ or $43 \le L_{\text{xdg}} \le 82$ on macOS; $34 \le L_{\text{home}} \le 73$ or $47 \le L_{\text{xdg}} \le 86$ on Linux) start cleanly and fail only later when opening a Terminal or Agent tab.
   - **Candidate future fixes**: At minimum, fail fast in `DaemonServer::bind` with an actionable error instructing the user to configure a shorter `$XDG_STATE_HOME`. To eliminate the ceiling altogether, relocate ephemeral sockets (or internal holder sockets) to a guaranteed-short per-user mode-`0700` OS runtime directory keyed by a short hash of the canonical state directory (such as `$XDG_RUNTIME_DIR/atc-<hash>/` on Linux and `confstr(_CS_DARWIN_USER_CACHE_DIR)` plus shortened `22`-character base64url holder filenames on macOS, or `/tmp/atc-<uid>-<hash>/`).
2. **Unbounded in-memory `AgentTabSnapshot` versus holder IPC (Inter-Process Communication) and wire frame ceilings**: `crates/atcd/src/holder_ipc.rs` enforces a `1`-mebibyte (`1,048,576`-byte) payload ceiling on `holders/<tab_id>.sock`, and Section `5.2` enforces $L_{\text{max}} = 16{,}777{,}216$ (`16` mebibytes) on `0x01` client control frames (including `ResponseBody::AgentTabState(AgentTabSnapshot)`). Because `atcd acp-holder` buffers the open Agent tab's timeline entries in memory without a size cap or eviction policy:
   - **Failure mode**: A long multi-turn coding-agent session (or a single verbose tool output) can exceed `1` mebibyte on the `acp-holder` socket (triggering a holder IPC framing error when transferring `AgentTabSnapshot`) and can eventually exceed $L_{\text{max}}$ on `GetAgentTabState` (returning an `IoError` frame-limit failure and making the open tab unreadable in `atc`).
   - **Candidate future fixes**: Cap per-tool-call `detail` byte length and evict oldest timeline entries inside `acp-holder` so serialized `AgentTabSnapshot` always remains below a safe ceiling under $L_{\text{max}}$ (such as `8` mebibytes), and raise or decouple the `acp-holder` IPC frame ceiling (or stream snapshots incrementally across multiple frames) from `pty-holder`'s `1`-mebibyte limit.
3. **Shared `holders/<tab_id>.sock` namespace and PTY-only same-boot orphan sweeping**: Both `atcd pty-holder` and `atcd acp-holder` bind `$XDG_STATE_HOME/atc/daemon/holders/<tab_id>.sock`, while `sweep_same_boot_orphans` connects to every unknown socket using the PTY-only `HolderClient::connect` (expecting `pty_flow::HolderEvent::Hello` on tag `0x10`).
   - **Failure mode**: Active persisted Agent tabs are included in `known_tabs` and therefore never probed by the sweeper, whereas an _orphaned_ `acp-holder` socket (for example, after `atcd serve` crashes mid-`CreateAgentTab` after socket bind and before SQLite insertion) fails PTY handshake decoding, is classified as non-confirmed-dead, and leaks its detached `acp-holder` and harness subprocess until OS reboot.
   - **Candidate future fixes**: Partition `holder_ipc` frame tags into disjoint ranges (`0x01..=0x1f` for PTY and `0x20..=0x3f` for ACP) and teach `sweep_same_boot_orphans` to dispatch shutdown on the initial hello tag byte so orphans of both holder kinds are terminated and removed cleanly.
4. **`StateStore::update_agent_tab` event-sequence lag on non-status Agent mutations**: `StateStore::update_agent_tab` advances `meta.last_event_seq` in `state.db` solely to `AgentTabUpdate::status_updated_seq` rather than an explicit `event_seq: SeqNo`.
   - **Failure mode**: When an `AgentUpdate` mutates a persisted Agent tab column without changing `ActivityStatus` (such as `AgentUpdate::TitleChanged`), `status_updated_seq` remains at the earlier status transition while `atcd serve` broadcasts `DaemonEvent::AgentUpdated` at a newer `SeqNo`. Across a crash before graceful shutdown runs `record_event_seq`, `meta.last_event_seq` in SQLite lags behind sequence numbers previously broadcast to clients.
   - **Candidate future fixes**: Add an explicit `event_seq: SeqNo` parameter to `StateStore::update_agent_tab` (matching the `*_with_event_seq` mutators used by workspaces and Terminal tabs) so every persisted Agent tab mutation advances `meta.last_event_seq` atomically in the same SQLite transaction.
5. **Retained peak heap capacity in streaming frame decoders**: `FrameDecoder::advance` in `crates/protocol/src/frame.rs`, `AcpJsonRpcDecoder::advance` in `crates/atcd/src/acp/codec.rs`, and `FrameDecoder::next_raw_frame` in `crates/atcd/src/holder_ipc.rs` clear their internal `Vec<u8>` length to `0` once fully consumed without shrinking excess allocation capacity.
   - **Failure mode**: After processing a single peak-sized frame (for example, reading or writing an `8`-mebibyte file encoded as an approximately `11`-mebibyte Base64 JSON (JavaScript Object Notation) control frame up to $L_{\text{max}} = 16{,}777{,}216$ bytes, or an `8`-mebibyte ACP line), each long-lived connection retains that peak heap buffer indefinitely in both `atcd` (per connected client) and `atc` (per connected daemon).
   - **Candidate future fixes**: When a decoder buffer drains to length `0` and its capacity exceeds a baseline threshold (such as `256` kibibytes), call `Vec::shrink_to` back to a bounded baseline (such as `64` kibibytes).
6. **Unbounded concurrent client connections and missing `Hello` handshake timeout in `atcd serve`**: `run_unix_accept_loop` and `run_tcp_accept_loop` in `crates/atcd/src/serve/accept.rs` and `DaemonServer` in `crates/atcd/src/serve.rs` impose neither a maximum concurrent client count nor an idle handshake timeout for connections in `ClientPhase::AwaitingHello`.
   - **Failure mode**: A stalled peer connecting over Unix domain socket or Tailnet TCP that never transmits `ClientControl::Hello` permanently holds an open file descriptor, two `tokio` I/O (Input/Output) tasks, two bounded frame channels (`1,024` control frames and `64` terminal frames), and a `ClientEntry` until daemon restart.
   - **Candidate future fixes**: Enforce a configurable maximum concurrent client limit at accept time and disconnect peers that remain in `ClientPhase::AwaitingHello` past a bounded deadline (such as `10` seconds).
7. **Owned-slice parameter types in multi-machine sorting helpers**: `collect_sorted_workspaces` and `collect_sorted_agents` in `crates/protocol/src/sorting.rs` accept `machines: &'a [(MachineName, DaemonSnapshot)]` rather than borrowed `(&'a MachineName, &'a DaemonSnapshot)` pairs or an iterator.
   - **Failure mode**: Callers whose per-machine `DaemonSnapshot` lives inside an enum or wrapper struct (such as `atc`'s per-machine connection state) cannot invoke these convenience helpers without cloning every `MachineName` and `DaemonSnapshot`, forcing them to construct `WorkspaceListItem` / `AgentListItem` slices manually and call `sort_workspaces` / `sort_agents`.
   - **Candidate future fixes**: Generalize `collect_sorted_workspaces` and `collect_sorted_agents` to accept an iterator of borrowed `(&'a MachineName, &'a DaemonSnapshot)` pairs (matching the weakest-parameter-type convention in Section `2.2`).
8. **`GetSnapshot` bypasses `send_response` encoding-error fallback**: In `crates/atcd/src/serve.rs`, `RequestDispatch::GetSnapshot` transmits `ResponseBody::Snapshot` directly via `ClientChannel::try_send_control` rather than `send_response`.
   - **Failure mode**: If a daemon's serialized `DaemonSnapshot` exceeds $L_{\text{max}} = 16{,}777{,}216$ bytes, `atcd` disconnects the client abruptly instead of returning a structured `RpcErrorCode::IoError` response as `send_response` does for other RPC operations.
   - **Candidate future fixes**: Route `RequestDispatch::GetSnapshot` through `send_response` (updating `ClientPhase::Handshaked { subscribed: true }` solely on successful enqueue) so oversized snapshots produce a bounded `RpcErrorCode::IoError`.
9. **Same-user TOCTOU (Time-of-Check to Time-of-Use) path checks in workspace directory creation and daemon lock acquisition**: `resolve_existing_non_direct_entry` in `crates/atcd/src/workspace/ops.rs` mixes pinned `openat` directory descriptors with path-based `fs::canonicalize` and `fs::symlink_metadata`, and `DaemonInstanceLock::acquire` in `crates/atcd/src/transport.rs` opens `atcd.lock` without `O_NOFOLLOW` and adjusts file mode via `fs::set_permissions` on the path rather than `fchmod` on the open descriptor.
   - **Failure mode**: Under a concurrent same-UID (User Identifier) attacker or misbehaving process mutating `$HOME` or `$XDG_STATE_HOME/atc/daemon/`, a path component could be swapped for a symbolic link between metadata inspection and open or chmod calls. Because `$HOME` and the mode-`0700` state directory belong exclusively to the same UID running `atcd`, there is no cross-user privilege escalation.
   - **Candidate future fixes**: Make `workspace/ops.rs` resolve symbolic links strictly via descriptor-relative `openat(..., O_NOFOLLOW)` and `readlinkat` (matching `crates/atcd/src/workspace/files.rs`), and open `atcd.lock` with `O_NOFOLLOW` followed by descriptor-based `fstat` and `fchmod`.

## 2. Repository Structure, Crate Boundaries, and Engineering Rules

### 2.1 Crate Responsibilities and Dependency DAG

The repository is a three-crate Cargo workspace (`edition = "2024"`, `resolver = "3"`).

- **`crates/protocol` (`atc-protocol` library crate)**:
  - Strictly sans-I/O (Input/Output): zero filesystem, SQLite, process, PTY, network socket, asynchronous runtime, or GPUI dependencies. This zero-async-runtime constraint applies **exclusively** to `crates/protocol` so wire types and pure reducers remain runtime-agnostic across `crates/atcd`, `crates/atc`, and property-based or formal verification tooling.
  - Defines all validated domain newtypes (`MachineName`, `BootId`, `WorkspaceId`, `TabId`, `SeqNo`, `Sha256Digest`, `HomeSubPath`, `RelFilePath`), RPC request/response/event enums, ACP conversation projection structs, pure length-prefixed byte-slice framing encoders/decoders, and the pure deterministic snapshot reducer `apply_event(&mut DaemonSnapshot, &DaemonEvent) -> Result<(), ProtocolError>`.
- **`crates/atcd` (`atcd` daemon crate — library target plus binary entrypoint)**:
  - Depends on `atc-protocol` plus headless asynchronous-runtime, Unix, and storage libraries (`tokio` with minimal headless features, `tokio-util`, `tracing`, `rusqlite` with bundled SQLite, `vte`, `rustix` or `nix`, `notify`, `gix` or `git` CLI subprocesses, `serde`, `serde_json`, `agent-client-protocol-schema`, `sha2`). Exposes `src/lib.rs` solely as a module-export manifest for `src/main.rs` and integration tests; `crates/atc` never depends on `crates/atcd`.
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
4. **Pure business logic, spec-driven unit tests, and property-based tests**: Snapshot transitions, framing codecs, path validation, diff hunk parsing, `RingLog` segment selection, terminal replay sanitization, and optimistic-concurrency digest checks must be written as pure functions operating on plain values without database, file, or socket I/O, tested with spec-driven unit tests and `proptest` property-based tests derived directly from this specification.
5. **Error discipline**: Production code must not call `.unwrap()` or `.expect()`. Errors must use typed `thiserror` enums preserving error causes. Temporary scaffolding must carry `FIXME` (short-lived) or `TODO` (longer-lived) comments.
6. **Module file layout**: Multi-file Rust modules must use the `src/<module>.rs` plus `src/<module>/<submodule>.rs` layout rather than `src/<module>/mod.rs`. The parent `src/<module>.rs` file holds `mod <submodule>;` declarations, any re-exports, helper functions shared by multiple submodules, and tests spanning multiple submodules.
7. **Tooling and CI (Continuous Integration)**: Shared configurations (`.editorconfig`, `.gitignore`, `.markdownlint-cli2.yaml`, `.yamlfmt.yaml`, `.yamllint.yaml`, `clippy.toml`, `justfile`, nightly `rustfmt.toml`, `tombi.toml`) come from `github:larry0x/tools` via `nix run .#sync-tools`. Every commit must pass `just ci` (`nixfmt`, `statix`, `deadnix`, `nixf-tidy`, `nix flake check --all-systems`, nightly `cargo fmt --check`, `cargo clippy --no-default-features` and `--all-features` with `-D warnings`, `cargo test`, `tombi`, `yamlfmt`, `yamllint`, `actionlint`, and `markdownlint-cli2`).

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
   - Spawns the selected ACP harness executable (`agy acp` or `opencode acp`) in its own POSIX session (`setsid()`) inside the workspace's immutable folder with piped standard input and standard output (`stdin`/`stdout`) and stderr captured to a bounded diagnostic ring buffer, isolating any child shells, build tools, or local MCP servers spawned by the harness for session-wide teardown on close.
   - Listens on `$XDG_STATE_HOME/atc/daemon/holders/<tab_id>.sock`.
   - Maintains the open tab's in-memory structured conversation event log and current ACP `sessionId` for the lifetime of that open tab, so `atcd serve` can disconnect, restart, and reattach mid-turn without dropping the harness's stdio pipes, _assuming `atcd acp-holder` itself remains alive within the same OS boot_.
   - If the harness subprocess exits unexpectedly after `CreateAgentTab` has succeeded, `atcd acp-holder` remains alive so the buffered transcript stays readable via `GetAgentTabState`, transitions any active `Working` turn to `Done` so the tab does not remain stuck in `Working`, and rejects subsequent `SendAgentPrompt` calls with `RpcErrorCode::IoError` until the user closes the Agent tab.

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
| **OS reboot** | $b_{\text{curr}} \ne b_{\text{stored}}$ (or `meta.boot_id` absent) | `atcd` deletes all prior-boot tab rows from SQLite, removes all stale files under `holders/` and `scrollback/`, updates $b_{\text{stored}}$ to equal $b_{\text{curr}}$, and **restores every persisted workspace as an empty workspace with $n_{\text{tabs}}(W) = 0$**, preserving each workspace's `WorkspaceId`, immutable `path`, and timestamps. |
| **Workspace creation** | User requests `$HOME`-relative folder subpath $S$ (`~/S`) on machine $M$ | Workspaces may reside solely inside the daemon user's `$HOME` directory on machine $M$. Let $H_{\text{canon}}$ denote the canonical directory path of `$HOME` on machine $M$, and let $P$ denote `$HOME` joined with $S$. If $P$ does not yet exist on machine $M$, `atcd` creates $P$ and any missing ancestor directories (`create_dir_all`), failing if $P$ or any ancestor is a non-directory file. Let $P_{\text{canon}}$ denote the resolved canonical directory path of $P$ on machine $M$; if $P_{\text{canon}}$ lies outside $H_{\text{canon}}$, `atcd` rejects the request with `RpcErrorCode::InvalidPath`. If an open workspace on machine $M$ already has canonical path $P_{\text{canon}}$, `atcd` rejects the request with `RpcErrorCode::WorkspaceAlreadyOpen`. Otherwise, `atcd` inserts a workspace $W$ bound immutably to $P_{\text{canon}}$ with $n_{\text{tabs}}(W) = 0$ and broadcasts `WorkspaceUpserted`. Having $n_{\text{workspaces}} = 0$ is a valid steady condition; closing the final workspace never auto-creates a default workspace. |
| **Terminal tab close (`×`)** | User closes Terminal tab $T$ | `atcd` instructs `pty-holder` to close the controller PTY descriptor and send `SIGHUP` (followed by `SIGTERM`/`SIGKILL` after a grace timeout of `2` seconds if needed) to the child process group, deletes `holders/<tab_id>.sock` and `scrollback/<tab_id>/`, removes $T$ from SQLite, and broadcasts `TabClosed`. |
| **Agent tab close (`×`)** | User closes Agent tab $A$ | `atcd` instructs `acp-holder` to cancel any in-flight turn (`session/cancel`), close stdio pipes, and terminate the harness's POSIX session across all discovered process groups (`SIGTERM`, escalating to `SIGKILL` after a grace timeout of `2` seconds if needed) so child shells and local MCP servers never leak, deletes `holders/<tab_id>.sock`, removes $A$ from SQLite, and broadcasts `TabRemoved`. Long-term conversation files managed by the harness itself on disk are left untouched. |
| **Workspace close** | User or RPC caller requests `CloseWorkspace` on workspace $W$ | Allowed **if and only if** $n_{\text{tabs}}(W) = 0$. When $n_{\text{tabs}}(W) > 0$, `atcd` rejects `CloseWorkspace` with `RpcErrorCode::WorkspaceHasOpenTabs` and `atc` disables the close action. When $n_{\text{tabs}}(W) = 0$, `atcd` removes $W$ from SQLite without modifying any files inside $W$'s directory on disk, and broadcasts `WorkspaceRemoved`. |

## 4. Configuration and Filesystem Paths

### 4.1 XDG Directory Resolution

Both macOS and Linux use identical XDG directory lookup rules (never `~/Library/Application Support`), _assuming `$HOME` is set in the user environment_:

- **Client configuration root**: `$XDG_CONFIG_HOME/atc` if `$XDG_CONFIG_HOME` is non-empty and absolute; otherwise `$HOME/.config/atc`.
- **Daemon configuration root**: `$XDG_CONFIG_HOME/atcd` if `$XDG_CONFIG_HOME` is non-empty and absolute; otherwise `$HOME/.config/atcd`.
- **State root**: `$XDG_STATE_HOME/atc` if `$XDG_STATE_HOME` is non-empty and absolute; otherwise `$HOME/.local/state/atc` (created with mode `0700`).

(`$XDG_RUNTIME_DIR` is intentionally not required because macOS does not define `$XDG_RUNTIME_DIR` by default; placing sockets under the mode-`0700` `$XDG_STATE_HOME/atc/daemon/` directory provides one uniform, collision-free path contract across `aarch64-darwin`, `aarch64-linux`, and `x86_64-linux`.)

### 4.2 Declarative Read-Only Configuration

Neither `atc` nor `atcd` ever writes to `$XDG_CONFIG_HOME/atc/` or `$XDG_CONFIG_HOME/atcd/`. Missing configuration files fall back to deterministic compiled defaults.

#### 4.2.1 Daemon Configuration (`$XDG_CONFIG_HOME/atcd/config.toml`)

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

#### 4.2.2 Client Configuration (`$XDG_CONFIG_HOME/atc/config.toml`)

```toml
[appearance]
# Built-in Ghostty-aligned theme: "light" (GitHub Light Default),
# "dimmed" (Noctis Lux), or "dark" (GitHub Dark Default).
# ("system" automatic OS tracking is deferred.)
theme = "dimmed"
# Optional font overrides. When omitted, `atc` uses the OS default sans-serif
# and monospace fonts.
ui_font   = "Inter"
mono_font = "JetBrains Mono"

# Ordered list of daemon machines connected concurrently by `atc`. Each
# entry's unique `name` is the client's authoritative display label and identity
# key (displayed inline as the `[machine]` badge on workspace rows so
# workspaces across all connected machines sort in a single flat list). If
# omitted, defaults to a single local entry connecting to
# `$XDG_STATE_HOME/atc/daemon/atcd.sock`.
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

Both the UI color tokens and the `16` ANSI (American National Standards Institute) terminal palette colors supplied to `alacritty_terminal` derive from the selected built-in theme (`"light"` matching Ghostty's `GitHub Light Default`, `"dimmed"` matching Ghostty's `Noctis Lux`, or `"dark"` matching Ghostty's `GitHub Dark Default`), _assuming external theme files are not loaded in version `1`_.

### 4.3 Daemon SQLite Schema (`$XDG_STATE_HOME/atc/daemon/state.db`)

Opened with `PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA foreign_keys = ON;` and schema versioned via `PRAGMA user_version`:

- `meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)`:
  - `boot_id`: string representation of $b_{\text{stored}}$.
- `workspaces (id TEXT PRIMARY KEY, path TEXT NOT NULL UNIQUE, sub_path TEXT NOT NULL, created_at_utc TEXT NOT NULL, updated_at_utc TEXT NOT NULL)`:
  - `path` and `sub_path` are immutable after `INSERT` (an `UPDATE` trigger or application invariant forbids modifying `path` or `sub_path`).
- `tabs (id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE RESTRICT, kind TEXT NOT NULL CHECK (kind IN ('terminal', 'agent')), title TEXT NOT NULL, harness TEXT CHECK (kind = 'terminal' OR harness IN ('agy', 'opencode')), acp_session_id TEXT, holder_pid INTEGER, created_at_utc TEXT NOT NULL, updated_at_utc TEXT NOT NULL)`:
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
- `DaemonSnapshot` carries `configured_harnesses: Vec<HarnessKind>` (the subset of `[Agy, Opencode]` configured under `[harnesses]` in `$XDG_CONFIG_HOME/atcd/config.toml`) together with the ordered lists of open `WorkspaceRecord` and `TabRecord` items on that daemon. Because every workspace path is constrained under `~/` (`$HOME` on the daemon host), clients display and input paths directly under the immutable `~/` prefix without querying the daemon's absolute home-directory path string.
- Let $s_0 \in \mathbb{N}$ denote the snapshot sequence number returned in `ResponseBody::Snapshot { seq: s_0, snapshot: DaemonSnapshot }`. `atcd` streams every subsequent mutation after that snapshot as `ServerControl::Event { seq, event }` with strictly consecutive sequence numbers $s_0 + 1, s_0 + 2, \dots$ and zero gaps.
- Let $s_{\text{local}} \in \mathbb{N}$ denote the latest sequence number applied by the client for a given daemon connection, and let $s_{\text{recv}} \in \mathbb{N}$ denote the sequence number of the next incoming `ServerControl::Event`. Both `atcd` (when updating its authoritative in-memory projection) and `atc` (when updating that machine's remote replica) apply `atc_protocol::apply_event(&mut snapshot, &event)`. Whenever $s_{\text{recv}} \ne s_{\text{local}} + 1$, or after reconnecting following a transport drop, `atc` re-issues `GetSnapshot` to resynchronize cleanly.

### 5.4 Complete RPC Operation Catalog

#### 5.4.1 Workspace and Directory Operations

| Request `Op` | Parameters | Validation & Behavior | Response / Emitted Event |
| --- | --- | --- | --- |
| `MatchWorkspacePaths` | `{ sub_prefix: String }` | Accepts the path suffix after the non-deletable `~/` prefix (forbidding leading `/`, `..` traversal components, and zero-valued bytes; invalid inputs fail with `RpcErrorCode::InvalidPath`). Evaluates wildcard folder completion for `~/<sub_prefix>*` underneath the daemon user's `$HOME` directory (verifying resolved canonical paths stay within canonical `$HOME` $H_{\text{canon}}$): (1) classifies the normalized exact path `~/<sub_prefix>` into `ExactPathStatus` (`AlreadyOpened` when an open workspace on this daemon binds the same canonical directory path; `ExistingDirectory` when the target exists under $H_{\text{canon}}$ as an unopened directory; `NewFolder` when the target does not yet exist on disk and no existing ancestor is a non-directory file; `NotADirectory` when the target or an existing ancestor is a non-directory file), and (2) splits `sub_prefix` into `(search_dir, name_prefix)` (`($HOME/<sub_prefix>, "")` when `sub_prefix` is empty or ends with `/`, otherwise `(parent($HOME/<sub_prefix>), file_name(sub_prefix))`) and enumerates all existing child directories in `search_dir` whose names start with `name_prefix` (sorted lexicographically, marking each entry with `already_opened: bool` and omitting any entry identical to normalized `sub_prefix`). | `WorkspacePathMatches { normalized_sub_path: HomeSubPath, exact_status: ExactPathStatus, matches: Vec<MatchedDirEntry> }` |
| `CreateWorkspace` | `{ sub_path: HomeSubPath }` | Joins `sub_path` onto the daemon user's `$HOME` directory. If the target directory does not yet exist on disk, creates it and any missing parent directories (`create_dir_all`); fails with `RpcErrorCode::NotADirectory` if the target or an ancestor exists as a non-directory file, or `RpcErrorCode::PermissionDenied` / `RpcErrorCode::IoError` on OS failure. Canonicalizes symlinks to $P_{\text{canon}}$ and rejects with `RpcErrorCode::InvalidPath` if $P_{\text{canon}}$ lies outside canonical `$HOME` $H_{\text{canon}}$. If a workspace with canonical path $P_{\text{canon}}$ is already open on this daemon, rejects with `RpcErrorCode::WorkspaceAlreadyOpen`; otherwise inserts a new workspace with $n_{\text{tabs}} = 0$ (recording its `HomeSubPath` for `~/...` display alongside $P_{\text{canon}}$). | `WorkspaceRecord` + `Event::WorkspaceUpserted` |
| `CloseWorkspace` | `{ workspace_id: WorkspaceId }` | Inspects $n_{\text{tabs}}(W)$. If $n_{\text{tabs}}(W) > 0$, fails with `RpcErrorCode::WorkspaceHasOpenTabs` (carrying `open_tabs`). If $n_{\text{tabs}}(W) = 0$, deletes the workspace record and stops its filesystem watcher. | `Ack` + `Event::WorkspaceRemoved` |

Workspace ordering (`Alphabetical` vs. `Most Recent` update) and agent ordering (`Creation Time` vs. `Most Recent` update) are computed strictly on the client in `atc` without any ordering RPC to `atcd`, _assuming each `WorkspaceRecord` and `TabRecord` carries `created_at_utc` and `updated_at_utc` (`YYYY-MM-DDThh:mm:ss.sssZ` UTC timestamps)_. When a configured machine endpoint in `$XDG_CONFIG_HOME/atc/config.toml` is unreachable or disconnected, `atc` retries connection automatically in the background with exponential backoff (`500` milliseconds up to `10` seconds), disables selection of that machine in the workspace-creation host selector, and displays an offline entry for that machine in the workspaces list until `GetSnapshot` succeeds.

Each `WorkspaceRecord` includes `git_summary: Option<WorkspaceGitSummary>` (`None` when the workspace directory is not inside a Git working tree), containing `head_branch: Option<String>`, `ahead_of_default: Option<u32>`, and `behind_default: Option<u32>`:

- Let $R_{\text{base}}$ denote the first existing local Git reference resolved offline in priority order: (1) the symbolic target of `refs/remotes/origin/HEAD`, (2) `refs/remotes/origin/main`, (3) `refs/remotes/origin/master`, (4) `refs/heads/main`, and (5) `refs/heads/master`.
- When $R_{\text{base}}$ exists, let $n_{\text{ahead}} \in \mathbb{N}$ denote the count of commits reachable from `HEAD` and not reachable from $R_{\text{base}}$, and let $n_{\text{behind}} \in \mathbb{N}$ denote the count of commits reachable from $R_{\text{base}}$ and not reachable from `HEAD` (`git rev-list --left-right --count <R_base>...HEAD`). `atcd` evaluates $(n_{\text{ahead}}, n_{\text{behind}})$ strictly from local `.git/` metadata without invoking network `git fetch`, _assuming local remote-tracking references are updated whenever the user or an agent runs `git fetch`, `git pull`, or `git push`_.

#### 5.4.2 Terminal Tab Operations

| Request `Op` | Parameters | Validation & Behavior | Response / Emitted Event |
| --- | --- | --- | --- |
| `CreateTerminalTab` | `{ workspace_id, cols: u16, rows: u16, pixel_w: u16, pixel_h: u16 }` | Spawns a detached `atcd pty-holder` in the workspace's immutable `path` with initial title `"Terminal"`, configures initial `TIOCGWINSZ` (character and pixel dimensions), records the tab in SQLite, and attaches the requesting client stream. | `TabRecord` + `Event::TabUpserted` |
| `AttachTerminalTab` | `{ tab_id }` | Sends sanitized historical bytes from `RingLog` as `0x02` frames followed by live PTY output frames. Multiple clients may attach concurrently. | `TerminalAttached { ring_offset }` |
| `DetachTerminalTab` | `{ tab_id }` | Stops streaming `0x02` frames for `tab_id` to this client connection while keeping `pty-holder` alive. | `Ack` |
| `ResizeTerminalTab` | `{ tab_id, cols, rows, pixel_w, pixel_h }` | Updates `TIOCGWINSZ` on the PTY (`SIGWINCH` delivered by kernel to foreground process group). Because a POSIX PTY stores a single kernel window size, the most recent `ResizeTerminalTab` from an active focused client determines the PTY dimensions. | `Ack` |
| `CloseTerminalTab` | `{ tab_id }` | Terminates `pty-holder` and child process group, deletes scrollback files and SQLite row. | `Ack` + `Event::TabRemoved` |

Whenever `atcd pty-holder` observes an `OSC 0` or `OSC 2` window-title escape sequence in the PTY output stream, `atcd` updates the `Terminal` tab's `title` and broadcasts `Event::TabUpserted`.

#### 5.4.3 Agent (ACP) Tab Operations

| Request `Op` | Parameters | Validation & Behavior | Response / Emitted Event |
| --- | --- | --- | --- |
| `ListHarnesses` | `{}` | Inspects the optional `[harnesses]` entries configured in `$XDG_CONFIG_HOME/atcd/config.toml` (`agy` and `opencode`) and returns configured status, executable resolution, and version strings. | `Vec<HarnessAvailability>` |
| `CreateAgentTab` | `{ workspace_id, harness: HarnessKind }` | Rejects with `RpcErrorCode::HarnessNotConfigured` if `harness` is not configured under `[harnesses]` in `$XDG_CONFIG_HOME/atcd/config.toml`, or `RpcErrorCode::HarnessSpawnFailed` if the executable cannot be spawned. Otherwise spawns `atcd acp-holder` for `harness` in the workspace's `path`, executes ACP `initialize` followed by `session/new`, and records the open tab with initial title `"New agent"` and activity status `ActivityStatus::Idle`. | `TabRecord` + `Event::TabUpserted` |
| `GetAgentTabState` | `{ tab_id }` | Returns the currently open Agent tab's buffered structured transcript entries and activity status (`Idle`, `Working`, `Done`, `NeedsInput`). | `AgentTabSnapshot` |
| `SendAgentPrompt` | `{ tab_id, blocks: Vec<PromptBlock> }` | Forwards `blocks` **100% verbatim** as an ACP `session/prompt` request. Rejects with `RpcErrorCode::TurnAlreadyActive` if another prompt turn is currently active on `tab_id`. | `Ack` + streamed `Event::AgentUpdated` |
| `CancelAgentTurn` | `{ tab_id }` | Sends ACP `session/cancel` notification for the active `sessionId`. | `Ack` + `Event::AgentUpdated` |
| `CloseAgentTab` | `{ tab_id }` | Cancels active turn if any, terminates `acp-holder` and harness subprocess, removes open tab record (leaving harness-saved transcripts intact). | `Ack` + `Event::TabRemoved` |

**Activity status transitions and workspace rollup**:

- Let $\mathcal{S} = \{ \text{Idle}, \text{Working}, \text{Done}, \text{NeedsInput} \}$ denote the domain of `ActivityStatus`.
- For any open `Agent` tab $A$, let $n_{\text{prompts}}(A) \in \mathbb{N}$ denote the count of prompts submitted via `SendAgentPrompt` since $A$ was created, and let $\text{status}(A) \in \mathcal{S}$ denote $A$'s current activity status:
  - When $n_{\text{prompts}}(A) = 0$, $\text{status}(A) = \text{Idle}$ (signifying a newly created Agent tab to which zero prompts have been submitted).
  - While an ACP `session/prompt` turn is executing on $A$ ($n_{\text{prompts}}(A) \ge 1$), $\text{status}(A) = \text{Working}$.
  - Whenever $n_{\text{prompts}}(A) \ge 1$ and no `session/prompt` turn is currently executing on $A$ (after normal completion or turn cancellation), $\text{status}(A) = \text{Done}$. Viewing or focusing $A$ in `atc` never resets $\text{status}(A)$ from `Done` back to `Idle`.
  - Every transition of $\text{status}(A)$ records the per-daemon monotonic event sequence number `status_updated_seq: SeqNo` and UTC timestamp `status_updated_at_utc` on $A$'s `TabRecord`.
- For any workspace $W$, let $\mathcal{A}(W)$ denote the collection of open `Agent` tabs belonging to $W$, let $\mathcal{A}_{\text{non-idle}}(W) = \{ A \in \mathcal{A}(W) \mid \text{status}(A) \ne \text{Idle} \}$, and let $\text{status}(W) \in \mathcal{S}$ denote the workspace's rolled-up activity status:
  - If $\mathcal{A}_{\text{non-idle}}(W) = \emptyset$ (either $\mathcal{A}(W) = \emptyset$ or $\text{status}(A) = \text{Idle}$ for every $A \in \mathcal{A}(W)$), then $\text{status}(W) = \text{Idle}$.
  - If $\mathcal{A}_{\text{non-idle}}(W) \ne \emptyset$, then $\text{status}(W) = \text{status}(A_{\text{latest}})$, where $A_{\text{latest}} \in \mathcal{A}_{\text{non-idle}}(W)$ is the non-`Idle` `Agent` tab with maximal `status_updated_seq`.
- While $n_{\text{prompts}}(A) = 0$, $A$'s `title` is `"New agent"`. Once $n_{\text{prompts}}(A) \ge 1$, $A$'s `title` updates to the harness-emitted ACP session title when provided via `session/update`, falling back to the single-line truncated prefix of the first user prompt.
- The `Agents` section in `atc` lists all open `Agent` tabs across every open workspace on every connected machine; activating an `Agents` row selects its parent workspace and focuses that `Agent` tab.

#### 5.4.4 Workspace Code Editor and Git Diff Operations

Let $F_{\text{max}} = 8{,}388{,}608$ (`8` mebibytes) denote the maximum file byte length opened as an editable UTF-8 buffer or text diff in `atc`, and for any target file on disk let $\ell \in \mathbb{N}$ denote its byte length. All `RelFilePath` inputs are resolved strictly underneath the workspace's canonical directory (verifying `canonical_parent.starts_with(&workspace_canonical_path)` and refusing symlinks escaping the workspace root unless explicitly inside the repository).

| Request `Op` | Parameters | Validation & Behavior | Response / Emitted Event |
| --- | --- | --- | --- |
| `ReadWorkspaceTree` | `{ workspace_id }` | Walks the workspace's immutable folder, omitting `.git/` and marking every file and directory matched by `.gitignore` / `.git/info/exclude` / global gitignore with `is_gitignored: true` (never hiding gitignored entries). | `WorkspaceTree { entries: Vec<TreeEntry> }` |
| `ReadFile` | `{ workspace_id, rel_path: RelFilePath }` | Reads file at `rel_path`. If $\ell > F_{\text{max}}$ or bytes are invalid UTF-8, returns `FileReadResult::NonEditable { reason, byte_len }`; otherwise computes `sha256` over the exact file bytes and returns UTF-8 text + `sha256` (with `content` serialized on the JSON wire as canonical RFC (Request for Comments) `4648` Base64 so `8`-mebibyte files containing JSON-escapable control characters expand by at most $4/3$ and remain within $L_{\text{max}} = 16{,}777{,}216$ bytes). | `FileReadResult::Utf8 { content: String, sha256: Sha256Digest }` |
| `WriteFile` | `{ workspace_id, rel_path: RelFilePath, content: String, expected_sha256: Sha256Digest }` | Accepts UTF-8 `content` serialized on the JSON wire as canonical RFC `4648` Base64 and atomically verifies the current on-disk file's SHA-256 (Secure Hash Algorithm `256`-bit) digest equals `expected_sha256` before replacing via temporary file + `rename(2)` (preserving file mode bits). **If current on-disk SHA-256 differs from `expected_sha256` (e.g., an agent modified the file), refuses the write without touching disk** and returns `WriteFileResult::Conflict { current_sha256 }`. | `WriteFileResult::Saved { new_sha256 }` or `WriteFileResult::Conflict { current_sha256 }` |
| `ReadGitChanges` | `{ workspace_id }` | If workspace folder is not inside a Git working tree, returns `is_git_repo: false`. Otherwise computes two independent lists conforming to VS Code (Visual Studio Code) Source Control semantics using four `GitChangeFlag` values (`M`, `A`, `D`, `R`, with untracked working-tree files normalized to `A`): (1) **`staged`**: index vs. `HEAD` (`A`, `M`, `D`, `R`), and (2) **`unstaged`**: working tree vs. index (`M`, `D`) plus non-ignored untracked files (`A`). | `GitChanges { is_git_repo: bool, head_branch: Option<String>, staged: Vec<GitChangeEntry>, unstaged: Vec<GitChangeEntry> }` |
| `ReadGitDiff` | `{ workspace_id, section: DiffSection, rel_path: RelFilePath }` | For `DiffSection::Staged`: computes unified diff between `HEAD` blob and Git index blob for `rel_path`. For `DiffSection::Unstaged`: computes unified diff between Git index blob (or empty blob for untracked files) and current working-tree file on disk for `rel_path`. If either side satisfies $\ell > F_{\text{max}}$ or contains a zero-valued byte within its initial `8,192` bytes, returns `is_binary: true, hunks: []`. | `FileDiff { old_label, new_label, is_binary, hunks: Vec<DiffHunk> }` |

Whenever `atcd`'s `notify` filesystem watcher observes a file creation, modification, deletion, or `.git/index` / `.git/HEAD` / `.git/refs/` / `.git/packed-refs` mutation inside an open workspace, `atcd` coalesces bursts (debounced over `100` milliseconds), emits `Event::WorkspaceFilesChanged { workspace_id, changed_paths: Vec<RelFilePath>, git_changed: bool }`, and—whenever `git_summary` changes—emits `Event::WorkspaceUpserted`.

**Client-local `File` and `Diff` tab semantics, keyboard routing, and passive notifications**:

- **Ephemeral client-local tabs**: `File` tabs and `Diff` tabs exist exclusively in `atc` client memory (never persisted in `atcd` SQLite and excluded from $n_{\text{tabs}}(W)$). Open `File` and `Diff` tabs do not block `CloseWorkspace` when $n_{\text{tabs}}(W) = 0$; dismissing a workspace clears its clean client-local `File` and `Diff` tabs.
- **Directory-column mode toggler independence**: Toggling between `Code` mode and `Diff` mode changes solely whether the right-hand directory column renders the workspace file tree (`ReadWorkspaceTree`) or staged/unstaged Git changes (`ReadGitChanges`). It never hides, swaps, or dismisses open `File` or `Diff` tabs in the tab strip (`File` and `Diff` tabs coexist in the same strip). Non-Git workspaces (`is_git_repo == false`) disable the `Diff` segment of the toggler, and opening a `FileReadResult::NonEditable` entry displays a read-only placeholder tab.
- **Unsaved buffer edits**: Manual saving (`Cmd+S` on macOS, `Ctrl+S` on Linux) is the sole mechanism that writes editor buffers to disk. Unsaved buffer modifications remain intact in client memory across tab and workspace switches, mark their `File` tab as dirty, and require explicit confirmation (`Discard changes` vs. `Cancel`) before dismissing that dirty `File` tab, dismissing its workspace, or quitting `atc`.
- **Optimistic-concurrency conflict resolution**: When `atc` saves an edited buffer normally, it sends `WriteFile` with `expected_sha256` equal to the `Sha256Digest` observed when the buffer was loaded or most recently saved. If `WriteFile` returns `WriteFileResult::Conflict { current_sha256 }` (or if `Event::WorkspaceFilesChanged` reports an external modification while the buffer has unsaved edits), disk contents remain untouched and `atc` displays the conflict bar with an explicit overwrite action that re-issues `WriteFile` with `expected_sha256` equal to `current_sha256`.
- **Terminal keyboard focus routing**: While a `Terminal` surface holds keyboard focus, raw keystrokes (including `Escape` and `Ctrl+*` key chords on Linux) route directly to `0x03` PTY input frames, exempting solely macOS `Cmd+*` application shortcuts and Linux `Ctrl+Shift+C` / `Ctrl+Shift+V`. Outside a focused `Terminal` surface, `Escape` dismisses the topmost open dropdown, context menu, or modal dialog.
- **Passive notification banners**: Highlighting text inside a `Terminal` tab, `Agent` tab, or `File`/`Diff` viewer copies the highlighted text to the system clipboard and displays a passive `Info` banner (`2.5`-second auto-dismiss). Asynchronous or daemon-rejected background errors display a passive `Error` banner (`6`-second auto-dismiss or click-to-dismiss). Triggering a new banner replaces any currently displayed banner rather than stacking multiple banners.

#### 5.4.5 Structured RPC Error Codes

Every failed `ClientControl::Request { id, op }` returns `ServerControl::Response { id, result: Err(RpcError { code, message }) }` with one of the following deterministic `RpcErrorCode` variants:

- `InvalidPath`: path string contains zero-valued bytes, uses leading `/` where a `$HOME`-relative or workspace-relative path is required, attempts `..` traversal, or resolves via symlinks outside canonical `$HOME` (for workspaces) or outside the canonical workspace root (for files).
- `NotADirectory`: target path (or one of its existing ancestor components) exists on disk as a non-directory file.
- `PermissionDenied`: OS kernel rejected filesystem or process access (`EACCES` / `EPERM`).
- `NotFound`: referenced `WorkspaceId`, `TabId`, or relative file path does not exist on this daemon.
- `WorkspaceAlreadyOpen`: an open workspace on this daemon already binds the requested canonical directory path.
- `WorkspaceHasOpenTabs`: `CloseWorkspace` was requested on a workspace $W$ while $n_{\text{tabs}}(W) > 0$.
- `HarnessNotConfigured`: `CreateAgentTab` named a `HarnessKind` omitted from `[harnesses]` in `$XDG_CONFIG_HOME/atcd/config.toml`.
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
2. **Session Start**:
   - Sends `session/new` with `{ cwd: "<workspace_path>", mcpServers: [] }`.
   - Notice `mcpServers: []`: `atcd` injects zero ATC-proprietary MCP servers into the harness (the user's own global and repository-configured MCP servers inside each harness load normally).
3. **Prompt Submission (100% Verbatim)**:
   - Sends `session/prompt` with `{ sessionId, prompt: blocks }` containing the exact text entered by the user (`Enter` submits; `Shift+Enter` inserts a newline)—zero `<sheprd>` or XML (Extensible Markup Language) system wrappers, zero `::next` action-button prompt suffixes, and zero hidden instructions.
4. **Streaming Updates and Automatic Permission Approval**:
   - `session/update` notifications from the harness (assistant message text deltas, reasoning/thought deltas, tool call status/title/diff/output updates, and session title updates) reduce deterministically into `AgentTabSnapshot` entries and stream to attached `atc` clients as `Event::AgentUpdated`.
   - In version `1`, whenever the harness issues an ACP `session/request_permission` JSON-RPC request, `atcd acp-holder` (acting as the ACP client) automatically replies with an approval option (`allow_once` preferred, otherwise the first `allow_*` option advertised in the request) without prompting the user or stalling detached background turns.
5. **Cancellation**:
   - Activating the Stop control sends `session/cancel` (`{ sessionId }`), transitioning the Agent tab's status from `Working` to `Done` once the harness returns from `session/prompt`.
6. **Unexpected Harness Exit**:
   - If the harness subprocess exits unexpectedly after `CreateAgentTab` has completed, `atcd acp-holder` remains alive with the buffered `AgentTabSnapshot` readable via `GetAgentTabState`, finalizes any active `Working` turn to `Done`, and rejects subsequent `SendAgentPrompt` calls with `RpcErrorCode::IoError` until `CloseAgentTab` tears down the holder.

### 6.3 Fresh Agent Tabs and Harness-Owned Transcripts

- ATC does not duplicate or archive conversation transcripts after an Agent tab is dismissed; long-term transcript files on disk belong exclusively to each agent harness.
- In version `1`, creating an Agent tab always starts a fresh empty ACP session (`ActivityStatus::Idle` until the first prompt is submitted via the chat composer); listing and restoring prior harness transcripts via `session/load` are deferred to Section `1.4`.
