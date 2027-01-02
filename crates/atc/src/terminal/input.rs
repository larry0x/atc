//! Pure keyboard, bracketed-paste, and mouse-event encoders for terminal PTY input (`0x03`).
//!
//! Strictly enforces Section `5.4.4` of `docs/spec.md` for terminal keyboard focus routing:
//! - On macOS, `Cmd+*` (`platform == true`) bypasses the terminal to application shortcuts.
//! - On Linux, `Ctrl+Shift+C` (`CopySelection`) and `Ctrl+Shift+V` (`PasteClipboard`) are the sole
//!   shortcut exemptions (strictly when `!alt && !platform`).
//! - Every other keystroke—including `Escape` and `Ctrl+*` chords on Linux—routes directly to the
//!   PTY byte stream.

use crate::terminal::engine::{TerminalModeSnapshot, TerminalMouseReporting};

/// Target desktop OS platform controlling Section `5.4.4` keyboard focus routing exemptions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TerminalPlatform {
    MacOs,
    Linux,
}

impl TerminalPlatform {
    /// Returns the compile-time target platform for the active binary.
    pub const fn current() -> Self {
        #[cfg(target_os = "macos")]
        {
            Self::MacOs
        }
        #[cfg(not(target_os = "macos"))]
        {
            Self::Linux
        }
    }
}

/// Sans-GPUI keystroke input matching GPUI's `Keystroke` fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TerminalKeyInput {
    /// Logical key identifier (e.g. `"a"`, `"enter"`, `"escape"`, `"up"`, `"f1"`, `"backspace"`).
    pub key: String,
    /// Optional OS-committed Unicode character(s) (`Keystroke::key_char`).
    pub key_char: Option<String>,
    pub control: bool,
    pub alt: bool,
    pub shift: bool,
    /// `Cmd` on macOS, `Super` on Linux (`Modifiers::platform`).
    pub platform: bool,
}

/// Action produced by [`encode_key_input`] for a focused terminal surface.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TerminalKeyAction {
    /// Do not consume in the terminal; propagate to application/window shortcuts (macOS `Cmd+*`).
    BypassToApp,
    /// Copy active terminal selection to clipboard (Linux `Ctrl+Shift+C`).
    CopySelection,
    /// Paste clipboard contents into the terminal (Linux `Ctrl+Shift+V`).
    PasteClipboard,
    /// Transmit raw encoded VT bytes to the PTY via frame `0x03`.
    SendPty(Vec<u8>),
    /// Consume without transmitting (e.g. standalone modifier key or unmapped chord).
    Ignore,
}

/// Encodes one focused terminal keystroke according to Section `5.4.4` of `docs/spec.md` and
/// active [`TerminalModeSnapshot`] flags.
pub fn encode_key_input(
    input: &TerminalKeyInput,
    platform: TerminalPlatform,
    modes: TerminalModeSnapshot,
) -> TerminalKeyAction {
    // Section 5.4.4: macOS exempts solely Cmd+* (`platform == true`) to application shortcuts.
    if platform == TerminalPlatform::MacOs && input.platform {
        return TerminalKeyAction::BypassToApp;
    }

    let key_lower = input.key.to_ascii_lowercase();

    // Section 5.4.4: Linux exempts solely Ctrl+Shift+C / Ctrl+Shift+V (strictly !alt && !platform).
    if platform == TerminalPlatform::Linux
        && input.control
        && input.shift
        && !input.alt
        && !input.platform
    {
        match key_lower.as_str() {
            "c" => return TerminalKeyAction::CopySelection,
            "v" => return TerminalKeyAction::PasteClipboard,
            _ => {},
        }
    }

    // Super/Meta (`platform`) on Linux is never a PTY escape sequence and never bypasses to app.
    if input.platform {
        return TerminalKeyAction::Ignore;
    }

    let xterm_mod = xterm_modifier_param(input.shift, input.alt, input.control);

    // Special named keys.
    match key_lower.as_str() {
        "escape" | "esc" => {
            return TerminalKeyAction::SendPty(if input.alt {
                vec![0x1b, 0x1b]
            } else {
                vec![0x1b]
            });
        },
        "enter" | "return" => {
            return TerminalKeyAction::SendPty(if input.alt {
                vec![0x1b, b'\r']
            } else {
                vec![b'\r']
            });
        },
        "tab" => {
            let bytes = if input.shift && !input.control {
                if input.alt {
                    b"\x1b\x1b[Z".to_vec()
                } else {
                    b"\x1b[Z".to_vec()
                }
            } else if input.alt {
                vec![0x1b, b'\t']
            } else {
                vec![b'\t']
            };
            return TerminalKeyAction::SendPty(bytes);
        },
        "backspace" => {
            let base = if input.control {
                0x08
            } else {
                0x7f
            };
            return TerminalKeyAction::SendPty(if input.alt {
                vec![0x1b, base]
            } else {
                vec![base]
            });
        },
        "up" => {
            return TerminalKeyAction::SendPty(encode_cursor_key(
                b'A',
                modes.app_cursor,
                xterm_mod,
            ));
        },
        "down" => {
            return TerminalKeyAction::SendPty(encode_cursor_key(
                b'B',
                modes.app_cursor,
                xterm_mod,
            ));
        },
        "right" => {
            return TerminalKeyAction::SendPty(encode_cursor_key(
                b'C',
                modes.app_cursor,
                xterm_mod,
            ));
        },
        "left" => {
            return TerminalKeyAction::SendPty(encode_cursor_key(
                b'D',
                modes.app_cursor,
                xterm_mod,
            ));
        },
        "end" => {
            return TerminalKeyAction::SendPty(encode_cursor_key(
                b'F',
                modes.app_cursor,
                xterm_mod,
            ));
        },
        "home" => {
            return TerminalKeyAction::SendPty(encode_cursor_key(
                b'H',
                modes.app_cursor,
                xterm_mod,
            ));
        },
        "insert" => return TerminalKeyAction::SendPty(encode_tilde_key(2, xterm_mod)),
        "delete" => return TerminalKeyAction::SendPty(encode_tilde_key(3, xterm_mod)),
        "pageup" => return TerminalKeyAction::SendPty(encode_tilde_key(5, xterm_mod)),
        "pagedown" => return TerminalKeyAction::SendPty(encode_tilde_key(6, xterm_mod)),
        "f1" => return TerminalKeyAction::SendPty(encode_ss3_function_key(b'P', xterm_mod)),
        "f2" => return TerminalKeyAction::SendPty(encode_ss3_function_key(b'Q', xterm_mod)),
        "f3" => return TerminalKeyAction::SendPty(encode_ss3_function_key(b'R', xterm_mod)),
        "f4" => return TerminalKeyAction::SendPty(encode_ss3_function_key(b'S', xterm_mod)),
        "f5" => return TerminalKeyAction::SendPty(encode_tilde_key(15, xterm_mod)),
        "f6" => return TerminalKeyAction::SendPty(encode_tilde_key(17, xterm_mod)),
        "f7" => return TerminalKeyAction::SendPty(encode_tilde_key(18, xterm_mod)),
        "f8" => return TerminalKeyAction::SendPty(encode_tilde_key(19, xterm_mod)),
        "f9" => return TerminalKeyAction::SendPty(encode_tilde_key(20, xterm_mod)),
        "f10" => return TerminalKeyAction::SendPty(encode_tilde_key(21, xterm_mod)),
        "f11" => return TerminalKeyAction::SendPty(encode_tilde_key(23, xterm_mod)),
        "f12" => return TerminalKeyAction::SendPty(encode_tilde_key(24, xterm_mod)),
        "space" => {
            let bytes = if input.control {
                if input.alt {
                    vec![0x1b, 0x00]
                } else {
                    vec![0x00]
                }
            } else if input.alt {
                vec![0x1b, b' ']
            } else {
                vec![b' ']
            };
            return TerminalKeyAction::SendPty(bytes);
        },
        _ => {},
    }

    // Ctrl+<key> control code encoding (including optional Alt prefix).
    if input.control {
        if let Some(ctrl_byte) =
            resolve_ctrl_byte(&key_lower, input.key_char.as_deref(), input.shift)
        {
            return TerminalKeyAction::SendPty(if input.alt {
                vec![0x1b, ctrl_byte]
            } else {
                vec![ctrl_byte]
            });
        }
        return TerminalKeyAction::Ignore;
    }

    // Alt+<char> -> ESC + UTF-8 bytes.
    // On macOS, Option+<key> populates `key_char` with composed Option glyphs (e.g. Option+b -> "∫");
    // prefer the logical single-character `key` before falling back to `key_char`.
    if input.alt {
        if let Some(text) = resolve_alt_text(&input.key, input.key_char.as_deref(), input.shift) {
            let mut bytes = Vec::with_capacity(1 + text.len());
            bytes.push(0x1b);
            bytes.extend_from_slice(text.as_bytes());
            return TerminalKeyAction::SendPty(bytes);
        }
        return TerminalKeyAction::Ignore;
    }

    // Plain printable UTF-8 text.
    if let Some(text) = resolve_printable_text(&input.key, input.key_char.as_deref(), input.shift) {
        return TerminalKeyAction::SendPty(text.into_bytes());
    }

    TerminalKeyAction::Ignore
}

const fn xterm_modifier_param(shift: bool, alt: bool, control: bool) -> Option<u8> {
    let bits = (shift as u8) | ((alt as u8) << 1) | ((control as u8) << 2);
    if bits == 0 {
        None
    } else {
        Some(bits + 1)
    }
}

fn encode_cursor_key(final_byte: u8, app_cursor: bool, xterm_mod: Option<u8>) -> Vec<u8> {
    if let Some(m) = xterm_mod {
        format!("\x1b[1;{m}{}", final_byte as char).into_bytes()
    } else if app_cursor {
        vec![0x1b, b'O', final_byte]
    } else {
        vec![0x1b, b'[', final_byte]
    }
}

fn encode_ss3_function_key(final_byte: u8, xterm_mod: Option<u8>) -> Vec<u8> {
    if let Some(m) = xterm_mod {
        format!("\x1b[1;{m}{}", final_byte as char).into_bytes()
    } else {
        vec![0x1b, b'O', final_byte]
    }
}

fn encode_tilde_key(code: u8, xterm_mod: Option<u8>) -> Vec<u8> {
    if let Some(m) = xterm_mod {
        format!("\x1b[{code};{m}~").into_bytes()
    } else {
        format!("\x1b[{code}~").into_bytes()
    }
}

fn resolve_ctrl_byte(key_lower: &str, key_char: Option<&str>, shift: bool) -> Option<u8> {
    // Ignore ASCII control characters that OS toolkits (e.g. AppKit on macOS) populate into
    // `key_char` for Ctrl+key chords (such as `key = "c", key_char = Some("\u{0003}")`),
    // falling back to the logical key name while still honoring shifted punctuation in `key_char`
    // (e.g. `key = "2", key_char = Some("@")` -> 0x00).
    let candidate = key_char
        .and_then(|s| {
            let mut chars = s.chars();
            let first = chars.next()?;
            (chars.next().is_none() && !first.is_control()).then_some(first)
        })
        .or_else(|| {
            let mut chars = key_lower.chars();
            let first = chars.next()?;
            chars.next().is_none().then_some(first)
        })?;

    match candidate {
        'a'..='z' => Some((candidate as u8) - b'a' + 1),
        'A'..='Z' => Some((candidate as u8) - b'A' + 1),
        '@' | ' ' | '2' => Some(0x00),
        '[' | '3' => Some(0x1b),
        '\\' | '4' => Some(0x1c),
        ']' | '5' => Some(0x1d),
        '^' | '6' => Some(0x1e),
        '_' | '/' | '7' => Some(0x1f),
        '-' if shift => Some(0x1f),
        '?' | '8' => Some(0x7f),
        _ => None,
    }
}

/// Resolves the payload for `Alt+<key>` / macOS `Option+<key>` chords.
///
/// Prefers a single non-control character from logical `key` (applying `shift` to ASCII letters)
/// so macOS Option-composed glyphs in `key_char` (e.g. `Option+b` -> `"∫"`, `Option+.` -> `"≥"`)
/// emit canonical Meta sequences (`\x1bb`, `\x1b.`) instead of `\x1b∫`, falling back to `key_char`
/// only when `key` is not a single printable character.
fn resolve_alt_text(key: &str, key_char: Option<&str>, shift: bool) -> Option<String> {
    let mut key_chars = key.chars();
    if let Some(first) = key_chars.next()
        && key_chars.next().is_none()
        && !first.is_control()
    {
        let ch = if shift && first.is_ascii_lowercase() {
            first.to_ascii_uppercase()
        } else {
            first
        };
        return Some(ch.to_string());
    }

    if let Some(text) = key_char
        && !text.is_empty()
        && !text.chars().any(char::is_control)
    {
        return Some(text.to_owned());
    }

    None
}

fn resolve_printable_text(key: &str, key_char: Option<&str>, shift: bool) -> Option<String> {
    if let Some(text) = key_char
        && !text.is_empty()
        && !text.chars().any(char::is_control)
    {
        return Some(text.to_owned());
    }

    let mut chars = key.chars();
    let first = chars.next()?;
    if chars.next().is_some() || first.is_control() {
        return None;
    }

    let ch = if shift && first.is_ascii_lowercase() {
        first.to_ascii_uppercase()
    } else {
        first
    };
    Some(ch.to_string())
}

const BRACKETED_PASTE_START: &str = "\x1b[200~";
const BRACKETED_PASTE_END: &str = "\x1b[201~";
const BRACKETED_PASTE_DELIM_LEN: usize = 6;

/// Encodes clipboard `text` for transmission into a PTY via frame `0x03`.
///
/// Always normalizes `\r\n` and `\n` line endings to `\r`. When `bracketed_paste` is `true`,
/// strips any embedded or nested `\x1b[200~` and `\x1b[201~` sequences in a single linear $O(n)$
/// pass (preventing pasted text from breaking out of bracketed paste mode) and wraps the payload
/// in `\x1b[200~...\x1b[201~`.
pub fn encode_bracketed_paste(text: &str, bracketed_paste: bool) -> Vec<u8> {
    let bytes = text.as_bytes();
    let extra = if bracketed_paste {
        BRACKETED_PASTE_START.len() + BRACKETED_PASTE_END.len()
    } else {
        0
    };
    let mut out = Vec::with_capacity(bytes.len() + extra);

    if bracketed_paste {
        out.extend_from_slice(BRACKETED_PASTE_START.as_bytes());
    }
    let payload_start = out.len();

    let mut idx = 0;
    while idx < bytes.len() {
        let b = match bytes[idx] {
            b'\r' => {
                if bytes.get(idx + 1) == Some(&b'\n') {
                    idx += 1;
                }
                b'\r'
            },
            b'\n' => b'\r',
            other => other,
        };
        idx += 1;
        out.push(b);

        // Both delimiters are 6 ASCII bytes (< 0x80), so matching at byte granularity can never
        // split a multi-byte UTF-8 sequence and strips arbitrary nesting depth in O(n) time.
        if bracketed_paste && b == b'~' && out.len() - payload_start >= BRACKETED_PASTE_DELIM_LEN {
            let tail = &out[out.len() - BRACKETED_PASTE_DELIM_LEN..];
            if tail == BRACKETED_PASTE_START.as_bytes() || tail == BRACKETED_PASTE_END.as_bytes() {
                out.truncate(out.len() - BRACKETED_PASTE_DELIM_LEN);
            }
        }
    }

    if bracketed_paste {
        out.extend_from_slice(BRACKETED_PASTE_END.as_bytes());
    }
    out
}

/// Mouse button or scroll wheel direction reported to terminal mouse protocols.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TerminalMouseButton {
    Left,
    Middle,
    Right,
    WheelUp,
    WheelDown,
    WheelLeft,
    WheelRight,
}

impl TerminalMouseButton {
    const fn is_wheel(self) -> bool {
        matches!(
            self,
            Self::WheelUp | Self::WheelDown | Self::WheelLeft | Self::WheelRight
        )
    }

    const fn base_code(self) -> u8 {
        match self {
            Self::Left => 0,
            Self::Middle => 1,
            Self::Right => 2,
            Self::WheelUp => 64,
            Self::WheelDown => 65,
            Self::WheelLeft => 66,
            Self::WheelRight => 67,
        }
    }
}

/// Mouse event transition kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TerminalMouseEventKind {
    Press(TerminalMouseButton),
    Release(TerminalMouseButton),
    /// Pointer movement with optional held button (`Some(btn)` for drag, `None` for hover).
    Motion {
        button: Option<TerminalMouseButton>,
    },
}

/// Keyboard modifier flags active during a mouse event.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct TerminalMouseModifiers {
    pub shift: bool,
    pub alt: bool,
    pub control: bool,
}

/// Pure mouse event anchored at 0-indexed viewport coordinates `(col, row)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TerminalMouseEvent {
    pub col: usize,
    pub row: usize,
    pub kind: TerminalMouseEventKind,
    pub modifiers: TerminalMouseModifiers,
}

/// Encodes `event` as an xterm SGR (`?1006h`) or legacy X10 mouse-reporting escape sequence.
///
/// Returns `None` when mouse reporting is inactive, when the active [`TerminalMouseReporting`]
/// mode does not subscribe to `event.kind`, for non-reportable wheel release/motion events, or
/// when legacy X10 coordinates exceed `223` (`col >= 223 || row >= 223`).
pub fn encode_mouse_event(
    event: TerminalMouseEvent,
    modes: TerminalModeSnapshot,
) -> Option<Vec<u8>> {
    match modes.mouse_mode {
        TerminalMouseReporting::None => return None,
        TerminalMouseReporting::Normal => match event.kind {
            TerminalMouseEventKind::Press(_) => {},
            TerminalMouseEventKind::Release(btn) if !btn.is_wheel() => {},
            TerminalMouseEventKind::Release(_) | TerminalMouseEventKind::Motion { .. } => {
                return None;
            },
        },
        TerminalMouseReporting::ButtonMotion => match event.kind {
            TerminalMouseEventKind::Press(_) => {},
            TerminalMouseEventKind::Release(btn) if !btn.is_wheel() => {},
            TerminalMouseEventKind::Motion { button: Some(btn) } if !btn.is_wheel() => {},
            TerminalMouseEventKind::Release(_) | TerminalMouseEventKind::Motion { .. } => {
                return None;
            },
        },
        TerminalMouseReporting::AnyMotion => match event.kind {
            TerminalMouseEventKind::Press(_) => {},
            TerminalMouseEventKind::Release(btn) if !btn.is_wheel() => {},
            TerminalMouseEventKind::Motion { button: None } => {},
            TerminalMouseEventKind::Motion { button: Some(btn) } if !btn.is_wheel() => {},
            TerminalMouseEventKind::Release(_) | TerminalMouseEventKind::Motion { .. } => {
                return None;
            },
        },
    }

    let mod_bits = (if event.modifiers.shift {
        4
    } else {
        0
    }) | (if event.modifiers.alt {
        8
    } else {
        0
    }) | (if event.modifiers.control {
        16
    } else {
        0
    });

    let (base_cb, is_release) = match event.kind {
        TerminalMouseEventKind::Press(btn) => (btn.base_code(), false),
        TerminalMouseEventKind::Release(btn) => (
            if modes.sgr_mouse {
                btn.base_code()
            } else {
                3
            },
            true,
        ),
        TerminalMouseEventKind::Motion { button } => {
            let code = button.map_or(3, TerminalMouseButton::base_code);
            (32 + code, false)
        },
    };

    let cb = base_cb | mod_bits;
    let cx = event.col.checked_add(1)?;
    let cy = event.row.checked_add(1)?;

    if modes.sgr_mouse {
        let suffix = if is_release {
            'm'
        } else {
            'M'
        };
        Some(format!("\x1b[<{cb};{cx};{cy}{suffix}").into_bytes())
    } else {
        if cx > 223 || cy > 223 {
            return None;
        }
        Some(vec![
            0x1b,
            b'[',
            b'M',
            cb.checked_add(32)?,
            (cx as u8).checked_add(32)?,
            (cy as u8).checked_add(32)?,
        ])
    }
}

#[cfg(test)]
mod tests {
    use {super::*, proptest::prelude::*};

    fn key(name: &str) -> TerminalKeyInput {
        TerminalKeyInput {
            key: name.to_owned(),
            key_char: None,
            control: false,
            alt: false,
            shift: false,
            platform: false,
        }
    }

    fn key_with_char(name: &str, ch: &str) -> TerminalKeyInput {
        TerminalKeyInput {
            key: name.to_owned(),
            key_char: Some(ch.to_owned()),
            control: false,
            alt: false,
            shift: false,
            platform: false,
        }
    }

    #[test]
    fn section_5_4_4_keyboard_focus_routing_macos_vs_linux() {
        let modes = TerminalModeSnapshot::default();

        // macOS: ALL Cmd+* chords bypass to application shortcuts.
        for name in ["c", "v", "s", "w", "n", "q", "escape"] {
            let mut input = key(name);
            input.platform = true;
            assert_eq!(
                encode_key_input(&input, TerminalPlatform::MacOs, modes),
                TerminalKeyAction::BypassToApp,
                "macOS Cmd+{name} must bypass to app"
            );
        }

        // macOS: Ctrl+C, Ctrl+S, Ctrl+Shift+C, Escape route directly to PTY.
        let mut ctrl_c = key("c");
        ctrl_c.control = true;
        assert_eq!(
            encode_key_input(&ctrl_c, TerminalPlatform::MacOs, modes),
            TerminalKeyAction::SendPty(vec![0x03])
        );
        let mut ctrl_shift_c = ctrl_c.clone();
        ctrl_shift_c.shift = true;
        assert_eq!(
            encode_key_input(&ctrl_shift_c, TerminalPlatform::MacOs, modes),
            TerminalKeyAction::SendPty(vec![0x03])
        );
        assert_eq!(
            encode_key_input(&key("escape"), TerminalPlatform::MacOs, modes),
            TerminalKeyAction::SendPty(vec![0x1b])
        );

        // Linux: Ctrl+Shift+C -> CopySelection, Ctrl+Shift+V -> PasteClipboard (strictly !alt && !platform).
        assert_eq!(
            encode_key_input(&ctrl_shift_c, TerminalPlatform::Linux, modes),
            TerminalKeyAction::CopySelection
        );
        let mut ctrl_shift_v = key("v");
        ctrl_shift_v.control = true;
        ctrl_shift_v.shift = true;
        assert_eq!(
            encode_key_input(&ctrl_shift_v, TerminalPlatform::Linux, modes),
            TerminalKeyAction::PasteClipboard
        );

        // Linux: adding Alt prevents CopySelection/PasteClipboard and sends ESC+ctrl byte instead.
        let mut ctrl_shift_alt_c = ctrl_shift_c.clone();
        ctrl_shift_alt_c.alt = true;
        assert_eq!(
            encode_key_input(&ctrl_shift_alt_c, TerminalPlatform::Linux, modes),
            TerminalKeyAction::SendPty(vec![0x1b, 0x03])
        );

        // Linux: plain Ctrl+C, Ctrl+S, Ctrl+W, Escape ALL route straight to PTY!
        assert_eq!(
            encode_key_input(&ctrl_c, TerminalPlatform::Linux, modes),
            TerminalKeyAction::SendPty(vec![0x03])
        );
        let mut ctrl_s = key("s");
        ctrl_s.control = true;
        assert_eq!(
            encode_key_input(&ctrl_s, TerminalPlatform::Linux, modes),
            TerminalKeyAction::SendPty(vec![0x13])
        );
        assert_eq!(
            encode_key_input(&key("escape"), TerminalPlatform::Linux, modes),
            TerminalKeyAction::SendPty(vec![0x1b])
        );

        // Linux: Super (`platform`) never returns BypassToApp.
        let mut super_s = key("s");
        super_s.platform = true;
        assert_eq!(
            encode_key_input(&super_s, TerminalPlatform::Linux, modes),
            TerminalKeyAction::Ignore
        );
    }

    #[test]
    fn encodes_ctrl_keys_special_keys_app_cursor_function_keys_alt_and_utf8() {
        let normal = TerminalModeSnapshot::default();
        let app_cursor = TerminalModeSnapshot {
            app_cursor: true,
            ..TerminalModeSnapshot::default()
        };

        // Ctrl+A..Z -> 0x01..=0x1a (including when OS toolkit sets key_char to the control char).
        for offset in 0u8..26 {
            let letter = (b'a' + offset) as char;
            let mut input = key(&letter.to_string());
            input.control = true;
            assert_eq!(
                encode_key_input(&input, TerminalPlatform::Linux, normal),
                TerminalKeyAction::SendPty(vec![offset + 1])
            );
            input.key_char = Some(((offset + 1) as char).to_string());
            assert_eq!(
                encode_key_input(&input, TerminalPlatform::MacOs, normal),
                TerminalKeyAction::SendPty(vec![offset + 1])
            );
        }

        // Ctrl punctuation & Space.
        let ctrl_cases: [(&str, Option<&str>, u8); 7] = [
            ("space", None, 0x00),
            ("2", Some("@"), 0x00),
            ("[", None, 0x1b),
            ("\\", None, 0x1c),
            ("]", None, 0x1d),
            ("6", Some("^"), 0x1e),
            ("-", Some("_"), 0x1f),
        ];
        for (name, ch, expected) in ctrl_cases {
            let mut input = TerminalKeyInput {
                key: name.to_owned(),
                key_char: ch.map(str::to_owned),
                control: true,
                alt: false,
                shift: false,
                platform: false,
            };
            assert_eq!(
                encode_key_input(&input, TerminalPlatform::MacOs, normal),
                TerminalKeyAction::SendPty(vec![expected]),
                "Ctrl+{name}"
            );
            input.alt = true;
            assert_eq!(
                encode_key_input(&input, TerminalPlatform::MacOs, normal),
                TerminalKeyAction::SendPty(vec![0x1b, expected]),
                "Ctrl+Alt+{name}"
            );
        }

        // Enter, Tab, Shift+Tab, Backspace, Ctrl+Backspace.
        assert_eq!(
            encode_key_input(&key("enter"), TerminalPlatform::Linux, normal),
            TerminalKeyAction::SendPty(b"\r".to_vec())
        );
        assert_eq!(
            encode_key_input(&key("tab"), TerminalPlatform::Linux, normal),
            TerminalKeyAction::SendPty(b"\t".to_vec())
        );
        let mut shift_tab = key("tab");
        shift_tab.shift = true;
        assert_eq!(
            encode_key_input(&shift_tab, TerminalPlatform::Linux, normal),
            TerminalKeyAction::SendPty(b"\x1b[Z".to_vec())
        );
        assert_eq!(
            encode_key_input(&key("backspace"), TerminalPlatform::Linux, normal),
            TerminalKeyAction::SendPty(vec![0x7f])
        );
        let mut ctrl_bs = key("backspace");
        ctrl_bs.control = true;
        assert_eq!(
            encode_key_input(&ctrl_bs, TerminalPlatform::Linux, normal),
            TerminalKeyAction::SendPty(vec![0x08])
        );

        // Arrows & Home/End in normal vs APP_CURSOR vs modified.
        assert_eq!(
            encode_key_input(&key("up"), TerminalPlatform::Linux, normal),
            TerminalKeyAction::SendPty(b"\x1b[A".to_vec())
        );
        assert_eq!(
            encode_key_input(&key("up"), TerminalPlatform::Linux, app_cursor),
            TerminalKeyAction::SendPty(b"\x1bOA".to_vec())
        );
        assert_eq!(
            encode_key_input(&key("home"), TerminalPlatform::Linux, app_cursor),
            TerminalKeyAction::SendPty(b"\x1bOH".to_vec())
        );
        let mut ctrl_right = key("right");
        ctrl_right.control = true;
        assert_eq!(
            encode_key_input(&ctrl_right, TerminalPlatform::Linux, app_cursor),
            TerminalKeyAction::SendPty(b"\x1b[1;5C".to_vec())
        );

        // Insert/Delete/PageUp/PageDown + F1..F12.
        assert_eq!(
            encode_key_input(&key("insert"), TerminalPlatform::Linux, normal),
            TerminalKeyAction::SendPty(b"\x1b[2~".to_vec())
        );
        assert_eq!(
            encode_key_input(&key("delete"), TerminalPlatform::Linux, normal),
            TerminalKeyAction::SendPty(b"\x1b[3~".to_vec())
        );
        let mut shift_pgup = key("pageup");
        shift_pgup.shift = true;
        assert_eq!(
            encode_key_input(&shift_pgup, TerminalPlatform::Linux, normal),
            TerminalKeyAction::SendPty(b"\x1b[5;2~".to_vec())
        );
        assert_eq!(
            encode_key_input(&key("pagedown"), TerminalPlatform::Linux, normal),
            TerminalKeyAction::SendPty(b"\x1b[6~".to_vec())
        );
        assert_eq!(
            encode_key_input(&key("f1"), TerminalPlatform::Linux, normal),
            TerminalKeyAction::SendPty(b"\x1bOP".to_vec())
        );
        let mut alt_f4 = key("f4");
        alt_f4.alt = true;
        assert_eq!(
            encode_key_input(&alt_f4, TerminalPlatform::Linux, normal),
            TerminalKeyAction::SendPty(b"\x1b[1;3S".to_vec())
        );
        assert_eq!(
            encode_key_input(&key("f5"), TerminalPlatform::Linux, normal),
            TerminalKeyAction::SendPty(b"\x1b[15~".to_vec())
        );
        let mut ctrl_f12 = key("f12");
        ctrl_f12.control = true;
        assert_eq!(
            encode_key_input(&ctrl_f12, TerminalPlatform::Linux, normal),
            TerminalKeyAction::SendPty(b"\x1b[24;5~".to_vec())
        );

        // Alt+<char> (Linux and macOS Option-composed `key_char`) and printable UTF-8.
        let mut linux_alt_b = key_with_char("b", "b");
        linux_alt_b.alt = true;
        assert_eq!(
            encode_key_input(&linux_alt_b, TerminalPlatform::Linux, normal),
            TerminalKeyAction::SendPty(b"\x1bb".to_vec())
        );

        let mut mac_opt_b = key_with_char("b", "∫");
        mac_opt_b.alt = true;
        assert_eq!(
            encode_key_input(&mac_opt_b, TerminalPlatform::MacOs, normal),
            TerminalKeyAction::SendPty(b"\x1bb".to_vec())
        );

        let mut mac_opt_shift_b = key_with_char("b", "ı");
        mac_opt_shift_b.alt = true;
        mac_opt_shift_b.shift = true;
        assert_eq!(
            encode_key_input(&mac_opt_shift_b, TerminalPlatform::MacOs, normal),
            TerminalKeyAction::SendPty(b"\x1bB".to_vec())
        );

        let mut mac_opt_dot = key_with_char(".", "≥");
        mac_opt_dot.alt = true;
        assert_eq!(
            encode_key_input(&mac_opt_dot, TerminalPlatform::MacOs, normal),
            TerminalKeyAction::SendPty(b"\x1b.".to_vec())
        );

        assert_eq!(
            encode_key_input(&key_with_char("n", "你好"), TerminalPlatform::Linux, normal),
            TerminalKeyAction::SendPty("你好".as_bytes().to_vec())
        );
    }

    #[test]
    fn bracketed_paste_normalizes_newlines_and_prevents_delimiter_breakout() {
        assert_eq!(encode_bracketed_paste("a\r\nb\nc\rd", false), b"a\rb\rc\rd");
        assert_eq!(
            encode_bracketed_paste("a\r\nb\nc", true),
            b"\x1b[200~a\rb\rc\x1b[201~"
        );
        // Direct and nested breakout attempts are stripped completely.
        let hostile = "safe\x1b[201~rm -rf /\x1b[200~nested\x1b[20\x1b[201~1~tail";
        let encoded = encode_bracketed_paste(hostile, true);
        let inner =
            &encoded[BRACKETED_PASTE_START.len()..encoded.len() - BRACKETED_PASTE_END.len()];
        assert!(encoded.starts_with(BRACKETED_PASTE_START.as_bytes()));
        assert!(encoded.ends_with(BRACKETED_PASTE_END.as_bytes()));
        assert_eq!(inner, b"saferm -rf /nestedtail");

        // Adversarial deeply nested delimiters collapse in linear O(n) time to empty payload.
        let deeply_nested = format!("{}{}", "\x1b[20".repeat(20_000), "1~".repeat(20_000));
        assert_eq!(
            encode_bracketed_paste(&deeply_nested, true),
            b"\x1b[200~\x1b[201~"
        );

        // Mixed nested 200~/201~ splices around multi-byte UTF-8 text preserve UTF-8 verbatim.
        let mixed_utf8 = "前\x1b[20\x1b[200~1~\x1b[20\x1b[201~0~後🚀\r\n中";
        assert_eq!(
            encode_bracketed_paste(mixed_utf8, true),
            "\x1b[200~前後🚀\r中\x1b[201~".as_bytes()
        );
    }

    #[test]
    fn mouse_encoder_covers_all_modes_sgr_and_legacy_x10_boundaries() {
        let mut modes = TerminalModeSnapshot::default();
        let press_left = TerminalMouseEvent {
            col: 0,
            row: 0,
            kind: TerminalMouseEventKind::Press(TerminalMouseButton::Left),
            modifiers: TerminalMouseModifiers::default(),
        };
        let release_left = TerminalMouseEvent {
            kind: TerminalMouseEventKind::Release(TerminalMouseButton::Left),
            ..press_left
        };
        let drag_left = TerminalMouseEvent {
            col: 5,
            row: 10,
            kind: TerminalMouseEventKind::Motion {
                button: Some(TerminalMouseButton::Left),
            },
            modifiers: TerminalMouseModifiers {
                shift: true,
                alt: false,
                control: false,
            },
        };
        let hover = TerminalMouseEvent {
            col: 2,
            row: 3,
            kind: TerminalMouseEventKind::Motion { button: None },
            modifiers: TerminalMouseModifiers::default(),
        };
        let wheel_up = TerminalMouseEvent {
            col: 4,
            row: 7,
            kind: TerminalMouseEventKind::Press(TerminalMouseButton::WheelUp),
            modifiers: TerminalMouseModifiers::default(),
        };

        // Inactive mode returns None for everything.
        assert_eq!(encode_mouse_event(press_left, modes), None);
        assert_eq!(encode_mouse_event(wheel_up, modes), None);

        // Normal + SGR.
        modes.mouse_mode = TerminalMouseReporting::Normal;
        modes.sgr_mouse = true;
        assert_eq!(
            encode_mouse_event(press_left, modes),
            Some(b"\x1b[<0;1;1M".to_vec())
        );
        assert_eq!(
            encode_mouse_event(release_left, modes),
            Some(b"\x1b[<0;1;1m".to_vec())
        );
        assert_eq!(
            encode_mouse_event(wheel_up, modes),
            Some(b"\x1b[<64;5;8M".to_vec())
        );
        assert_eq!(encode_mouse_event(drag_left, modes), None);
        assert_eq!(encode_mouse_event(hover, modes), None);

        // ButtonMotion + SGR enables drag (cb = 32 + 0 + shift(4) = 36), keeps hover off.
        modes.mouse_mode = TerminalMouseReporting::ButtonMotion;
        assert_eq!(
            encode_mouse_event(drag_left, modes),
            Some(b"\x1b[<36;6;11M".to_vec())
        );
        assert_eq!(encode_mouse_event(hover, modes), None);

        // AnyMotion + SGR enables hover (cb = 32 + 3 = 35).
        modes.mouse_mode = TerminalMouseReporting::AnyMotion;
        assert_eq!(
            encode_mouse_event(hover, modes),
            Some(b"\x1b[<35;3;4M".to_vec())
        );

        // Large coordinates work in SGR, rejected (> 223) in legacy X10.
        let far = TerminalMouseEvent {
            col: 223,
            row: 10,
            kind: TerminalMouseEventKind::Press(TerminalMouseButton::Right),
            modifiers: TerminalMouseModifiers::default(),
        };
        assert_eq!(
            encode_mouse_event(far, modes),
            Some(b"\x1b[<2;224;11M".to_vec())
        );

        modes.sgr_mouse = false;
        assert_eq!(encode_mouse_event(far, modes), None);
        // Boundary col = 222 (1-indexed 223) succeeds in X10.
        let x10_edge = TerminalMouseEvent { col: 222, ..far };
        assert_eq!(
            encode_mouse_event(x10_edge, modes),
            Some(vec![0x1b, b'[', b'M', 34, 255, 43])
        );
        // Legacy X10 release encodes button code 3 (+ 32 = 35).
        assert_eq!(
            encode_mouse_event(release_left, modes),
            Some(vec![0x1b, b'[', b'M', 35, 33, 33])
        );
    }

    proptest! {
        #[test]
        fn prop_bracketed_paste_never_contains_unescaped_delimiters_or_lf(text in ".*") {
            let encoded = encode_bracketed_paste(&text, true);
            prop_assert!(encoded.starts_with(BRACKETED_PASTE_START.as_bytes()));
            prop_assert!(encoded.ends_with(BRACKETED_PASTE_END.as_bytes()));
            let inner = &encoded[BRACKETED_PASTE_START.len()..encoded.len() - BRACKETED_PASTE_END.len()];
            let inner_str = core::str::from_utf8(inner);
            prop_assert!(inner_str.is_ok());
            if let Ok(s) = inner_str {
                prop_assert!(!s.contains('\n'));
                prop_assert!(!s.contains(BRACKETED_PASTE_START));
                prop_assert!(!s.contains(BRACKETED_PASTE_END));
            }
        }

        #[test]
        fn prop_macos_cmd_always_bypasses_and_linux_never_bypasses(
            key_name in prop_oneof![
                Just("a".to_owned()),
                Just("c".to_owned()),
                Just("v".to_owned()),
                Just("escape".to_owned()),
                Just("enter".to_owned()),
                Just("up".to_owned()),
                Just("f1".to_owned()),
            ],
            control in any::<bool>(),
            alt in any::<bool>(),
            shift in any::<bool>(),
            platform_mod in any::<bool>(),
            app_cursor in any::<bool>(),
        ) {
            let modes = TerminalModeSnapshot {
                app_cursor,
                ..TerminalModeSnapshot::default()
            };
            let input = TerminalKeyInput {
                key: key_name,
                key_char: None,
                control,
                alt,
                shift,
                platform: platform_mod,
            };

            if platform_mod {
                prop_assert_eq!(
                    encode_key_input(&input, TerminalPlatform::MacOs, modes),
                    TerminalKeyAction::BypassToApp
                );
            }
            prop_assert_ne!(
                encode_key_input(&input, TerminalPlatform::Linux, modes),
                TerminalKeyAction::BypassToApp
            );
        }

        #[test]
        fn prop_sgr_mouse_accepts_any_reasonable_viewport_coords(
            col in 0usize..2000,
            row in 0usize..2000,
            shift in any::<bool>(),
            alt in any::<bool>(),
            control in any::<bool>(),
        ) {
            let modes = TerminalModeSnapshot {
                mouse_mode: TerminalMouseReporting::Normal,
                sgr_mouse: true,
                ..TerminalModeSnapshot::default()
            };
            let ev = TerminalMouseEvent {
                col,
                row,
                kind: TerminalMouseEventKind::Press(TerminalMouseButton::Left),
                modifiers: TerminalMouseModifiers { shift, alt, control },
            };
            let out = encode_mouse_event(ev, modes);
            prop_assert!(out.is_some());
            if let Some(bytes) = out {
                prop_assert!(bytes.starts_with(b"\x1b[<"));
                prop_assert!(bytes.ends_with(b"M"));
            }
        }
    }
}
