# ATC — Implementation Roadmap

This document tracks the incremental implementation of **ATC (Agent Traffic Control)**. Unlike [spec.md](./spec.md)—which serves as the stable architectural and behavioral specification—this roadmap is a live tracking document updated as phases are decomposed into PRs (Pull Requests) and merged into `main`.

Implementation proceeds in small, reviewable PRs against `main`, each passing `just ci` (Continuous Integration), _assuming [spec.md](./spec.md) remains the authoritative behavioral specification and `design/atc.fig` remains the authoritative UI (User Interface) design specification_.

## Phase 1 — `atc-protocol` (`crates/protocol`)

Shared wire data structures, validated domain newtypes, multiplexed framing codec, and pure deterministic snapshot reducers, with zero filesystem, database, subprocess, network socket, asynchronous runtime, or GPUI (Graphics Processing Unit-accelerated User Interface) dependencies.

- [x] **PR 1.1 — Dependencies, error hierarchy, and validated domain newtypes**:
  - Configure minimal dependencies (`serde`, `thiserror`, and `uuid` with `default-features = false`) in `crates/protocol/Cargo.toml`, isolating the initial `Cargo.lock` additions to this PR.
  - Implement `ProtocolError` and every validated zero-cost domain newtype (`MachineName`, UUID (Universally Unique Identifier)-backed `WorkspaceId` and `TabId`, `RequestId`, `SeqNo`, UTC (Coordinated Universal Time) timestamp `UtcTimestamp`, SHA-256 (Secure Hash Algorithm `256`-bit) digest `Sha256Digest`, `$HOME`-relative workspace subpath `HomeSubPath`, and workspace-relative file path `RelFilePath`) with private inner fields, fallible `try_new` constructors, and invariant-enforcing `serde::Deserialize` implementations.
  - Add spec-driven unit tests covering lexical path traversal rejection (`..` and leading `/`), zero-valued byte rejection, digest validation, timestamp validation, and deserialization parity with `try_new`.
- [x] **PR 1.2 — RPC (Remote Procedure Call) wire schema and multiplexed framing codec**:
  - Add `serde_json` to `crates/protocol/Cargo.toml` and define all domain records and JSON (JavaScript Object Notation) wire messages: `DaemonSnapshot`, `WorkspaceRecord`, `WorkspaceGitSummary`, `TabRecord`, `HarnessKind`, `ActivityStatus`, `RpcErrorCode` and `RpcError`, all `RequestOp` and `ResponseBody` variants, `DaemonEvent`, `ClientControl`, `ServerControl`, file and Git diff structures (letting $F_{\text{max}} = 8{,}388{,}608$ denote the maximum editable UTF-8 (Unicode Transformation Format — `8`-bit) file byte length), and ACP (Agent Client Protocol) transcript projection structures (`PromptBlock`, `AgentTabSnapshot`).
  - Implement the length-prefixed framing encoder and incremental streaming byte decoder for frame tags `0x01` (JSON control), `0x02` (PTY (Pseudo-Terminal) binary output), `0x03` (PTY binary input), and `0x04` (PTY flow-control acknowledgment). Let $L \in \mathbb{N}$ denote the declared payload byte length of an incoming frame and let $L_{\text{max}} = 16{,}777{,}216$ denote the maximum permitted frame payload byte length; the decoder rejects any header with $L > L_{\text{max}}$ immediately.
  - Add spec-driven unit tests for JSON round-trips, partial and coalesced stream decoding, acceptance at $L = L_{\text{max}}$, and protocol-violation rejection for $L > L_{\text{max}}$.
- [x] **PR 1.3 — Pure deterministic reducers, workspace activity rollup, and client-side sorting**:
  - Implement the pure snapshot reducer `apply_event` and sequence-continuity verifier: letting $s_{\text{local}} \in \mathbb{N}$ denote the latest applied event sequence number for a daemon connection and $s_{\text{recv}} \in \mathbb{N}$ denote the incoming event sequence number, `apply_sequenced_event` applies the mutation when $s_{\text{recv}} = s_{\text{local}} + 1$ and returns a resynchronization-required error whenever $s_{\text{recv}} \ne s_{\text{local}} + 1$.
  - Implement the pure rolled-up workspace `ActivityStatus` computation (returning `Idle` when zero non-`Idle` Agent tabs belong to the workspace, and otherwise returning the `ActivityStatus` of the non-`Idle` Agent tab with maximal `status_updated_seq`), the pure `AgentTabSnapshot` update reducer (`Idle` to `Working` to `Done` transitions and `"New agent"` title fallback rules), and pure client-side sorting comparators for the `Spaces` and `Agents` sections of the left-hand sidebar.
  - Add exhaustive transition and ordering unit tests derived from Sections `3.4`, `5.3`, and `5.4.3` of [spec.md](./spec.md).

## Phase 2 — `atcd` (`crates/atcd`) Core and Terminals

Headless coordinator daemon and detached POSIX (Portable Operating System Interface) PTY holder architecture in `crates/atcd` (structured as a library target plus thin binary entrypoint, with zero `gpui` or graphics/windowing system library dependencies).

- [x] **PR 2.1 — XDG (Cross-Desktop Group) paths, read-only daemon configuration, and transport security guards**:
  - Add minimal headless dependencies for configuration and Unix credential/network inspection to `crates/atcd/Cargo.toml`, and split `crates/atcd` into `src/lib.rs` and `src/main.rs` so each subsystem can be tested directly.
  - Implement XDG directory resolution (`$XDG_CONFIG_HOME/atc` falling back to `$HOME/.config/atc`, and mode-`0700` `$XDG_STATE_HOME/atc` falling back to `$HOME/.local/state/atc`), read-only `$XDG_CONFIG_HOME/atc/atcd.toml` parsing with deterministic compiled defaults, and OS (Operating System) boot-identifier lookup (`kern.bootsessionuuid` on `aarch64-darwin` and `/proc/sys/kernel/random/boot_id` on `aarch64-linux` and `x86_64-linux`).
  - Implement the Tailscale and loopback TCP (Transmission Control Protocol) IP (Internet Protocol) validator (permitting IPv4 (Internet Protocol version `4`) addresses in `100.64.0.0/10` and `127.0.0.0/8` and IPv6 (Internet Protocol version `6`) addresses in `fd7a:115c:a1e0::/48` and `::1`, while rejecting `0.0.0.0`, `::`, LAN (Local Area Network), and public addresses on both bind configuration and accepted remote peers) together with mode-`0600` Unix domain socket binding and peer effective-UID (User Identifier) verification (`LOCAL_PEERCRED` on macOS, `SO_PEERCRED` on Linux), accompanied by unit and local socket tests.
- [ ] **PR 2.2 — SQLite WAL (Write-Ahead Logging) persistence and boot-lifecycle reconciliation**:
  - Add bundled `rusqlite` (`default-features = false`, `features = ["bundled"]`) and `uuid` (`features = ["v4"]`) to `crates/atcd/Cargo.toml`, and initialize `$XDG_STATE_HOME/atc/daemon/state.db` in WAL mode with `PRAGMA foreign_keys = ON` and `PRAGMA user_version` schema management.
  - Implement the `meta`, `workspaces` (enforcing immutable `path` and `sub_path` after insertion), and `tabs` (enforcing `ON DELETE RESTRICT` onto `workspaces(id)`) tables, workspace and tab storage operations, and `DaemonSnapshot` reconstruction.
  - Implement deterministic startup boot-identifier reconciliation: letting $b_{\text{curr}}$ denote the current OS boot identifier, $b_{\text{stored}}$ denote the boot identifier recorded in `meta`, and for any workspace $W$ letting $n_{\text{tabs}}(W) \in \mathbb{N}$ denote the count of open session tabs belonging to $W$, startup preserves surviving tab rows when $b_{\text{curr}} = b_{\text{stored}}$ and purges all prior-boot tab rows, `holders/` sockets, and `scrollback/` directories while restoring every persisted workspace with $n_{\text{tabs}}(W) = 0$ whenever $b_{\text{curr}} \ne b_{\text{stored}}$, verified by unit tests covering both same-boot and simulated-reboot transitions.
- [ ] **PR 2.3 — Two-segment `RingLog`, replay sanitizer, OSC (Operating System Command) title scanner, and detached `pty-holder`**:
  - Implement the two-segment circular disk scrollback log (`RingLog` over `a.log` and `b.log` with `ATCRING1` headers): letting $S_{\text{seg}} = 4{,}194{,}304$ denote the maximum payload byte capacity of one segment, $H_{\text{seg}} = 24$ denote the fixed header byte length, and $B_{\text{tab}} \in \mathbb{N}$ denote total scrollback disk bytes consumed by one open Terminal tab, rotation enforces $B_{\text{tab}} \le 2(S_{\text{seg}} + H_{\text{seg}}) = 8{,}388{,}656$ bytes with crash-tolerant segment recovery.
  - Implement the pure terminal replay escape-sequence sanitizer (stripping Device Attributes, Cursor Position Report `\x1b[6n`, and `OSC 10` and `11` queries across chunk boundaries, and appending `\x1b[?1049l\x1b[0m` when the child process has exited) and the streaming `OSC 0` and `OSC 2` window-title scanner.
  - Implement the detached `atcd pty-holder` subprocess (`setsid()`, `openpty(3)` allocation with initial `TIOCGWINSZ`, login-shell spawning in the workspace directory, private mode-`0600` `holders/<tab_id>.sock` listener, continuous `RingLog` draining while `atcd serve` is disconnected, and `SIGHUP` followed after `2` seconds by `SIGTERM`/`SIGKILL` process-group termination), verified by pure unit tests and multi-process holder disconnect/reattach integration tests.
- [ ] **PR 2.4 — Multiplexed `atcd serve` coordinator, terminal RPC streaming, and restart/reboot integration tests**:
  - Implement the CLI (Command-Line Interface) dispatcher (`atcd serve` default mode and `atcd pty-holder` internal subcommand) and multiplexed `atcd serve` connection loop over `atcd.sock` and validated Tailscale TCP endpoints using `atc-protocol` framing (`0x01`–`0x04`).
  - Wire `Hello`, `GetSnapshot`, consecutive `ServerControl::Event` broadcasting backed by `SequencedSnapshot`, basic `CreateWorkspace` and `CloseWorkspace` (`RpcErrorCode::WorkspaceHasOpenTabs` when $n_{\text{tabs}}(W) > 0$), `ListHarnesses`, all five Terminal tab RPC operations (`CreateTerminalTab`, `AttachTerminalTab`, `DetachTerminalTab`, `ResizeTerminalTab`, and `CloseTerminalTab`), `OSC 0`/`2` `Event::TabUpserted` title updates, multi-client `RingLog` replay plus live `0x02`/`0x03` PTY streaming with `0x04` flow-control windowing, and same-boot startup reattachment to surviving `holders/<tab_id>.sock` processes.
  - Add headless end-to-end integration tests verifying multi-client terminal streaming, same-boot `atcd serve` termination and restart without interrupting active shell commands or losing scrollback output, and simulated OS reboot restoring empty workspaces.

## Phase 3 — `atcd` (`crates/atcd`) Workspace Paths, Files, and Git Diffs

- [ ] `MatchWorkspacePaths` (`~/<sub_prefix>*` folder completion), missing-folder automatic creation and duplicate canonical-path rejection in `CreateWorkspace`, `ReadWorkspaceTree` (marking `.gitignore`-matched entries without hiding them), `ReadFile` and `WriteFile` (atomic `expected_sha256` conflict detection and guarded overwrite), `ReadGitChanges` and `ReadGitDiff` (`M`, `A`, `D`, and `R` flags, staged index versus `HEAD` and unstaged working tree versus index, and `8`-mebibyte and binary guards), offline local `WorkspaceGitSummary` ahead/behind commit counts, and debounced `notify` filesystem watcher events.

## Phase 4 — `atcd` (`crates/atcd`) Pure ACP Supervisor

- [ ] Detached `atcd acp-holder` for `agy acp` and `opencode acp` over standard input and standard output, `initialize` and `session/new`, verbatim `session/prompt`, `session/update` reducer, automatic `session/request_permission` approval, and `session/cancel`, verified against deterministic mock ACP subprocesses.

## Phase 5 — `atc` (`crates/atc`) Design System and Client Bridge

- [ ] Compile-time design tokens (`"light"`, `"dimmed"`, and `"dark"` themes; `typeSm`, `typeMd`, and `typeLg` typography scale; spacing and elevation tokens) and reusable GPUI component modules implementing `design/atc.fig`, `atc --catalog` visual gallery window, and multi-machine background socket worker with exponential-backoff reconnection maintaining live `DaemonSnapshot` replicas per configured tailnet machine.

## Phase 6 — `atc` (`crates/atc`) Main Window, Sidebar, Terminal Tabs, and Agent Chat Tabs

- [ ] Window shell with manual split/merged tab-strip toggle, flat multi-machine `Spaces` and `Agents` lists in the left-hand sidebar with single-button cycling sort controls and `[machine]` / `[workspace]` badges, `alacritty_terminal` GPU (Graphics Processing Unit) cell renderer, and native ACP chat timeline (with expandable thought and tool-call rows and idle/working composer variants) conforming to `design/atc.fig`.

## Phase 7 — `atc` (`crates/atc`) Workspace Code Editor and Git Diff Pane

- [ ] File tree and staged/unstaged changed-files column with independent `Code`/`Diff` directory-column mode toggler, coexisting client-local `File` and `Diff` tabs, `ropey` UTF-8 text editor with dirty-buffer dismissal confirmation and save-conflict overwrite bar, read-only non-editable file placeholder, and unified diff viewer conforming to `design/atc.fig`.

## Phase 8 — Nix Packaging and Service Modules

- [ ] `packages.{atc,atcd}` derivations in `flake.nix` (including a macOS `.app` bundle for `atc` and headless-clean Nix closure verification for `atcd`), together with NixOS (`systemd` user service), `nix-darwin` (`launchd` user agent), and `home-manager` declarative configuration generator modules.
