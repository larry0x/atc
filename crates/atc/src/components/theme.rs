use {
    crate::{
        components::{tokens::Elevation, typography::Typography},
        config::{AppearanceConfig, ThemeName},
    },
    gpui::{BoxShadow, Global, Hsla, Rgba},
};

/// Modal backdrop scrim opacity matching `Modal Backdrop Scrim` across Page 2 of `design/atc.fig`.
pub const SCRIM_BACKDROP_ALPHA: f32 = 0.28;

/// Sealed 8-bit-per-channel RGBA color value from the design system.
///
/// External modules cannot construct arbitrary colors directly; instances are
/// obtainable exclusively through [`Theme`], [`UiPalette`], and [`TerminalPalette`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RgbaColor([u8; 4]);

impl RgbaColor {
    /// Constructs an opaque color from a `0xRRGGBB` literal (restricted to `theme.rs`).
    const fn from_rgb(hex: u32) -> Self {
        let [_, r, g, b] = hex.to_be_bytes();
        Self([r, g, b, 0xff])
    }

    /// Constructs a color with explicit alpha from a `0xRRGGBBAA` literal (restricted to `theme.rs`).
    const fn from_rgba(hex: u32) -> Self {
        Self(hex.to_be_bytes())
    }

    /// Returns the red channel (`0..=255`).
    pub const fn r(self) -> u8 {
        self.0[0]
    }

    /// Returns the green channel (`0..=255`).
    pub const fn g(self) -> u8 {
        self.0[1]
    }

    /// Returns the blue channel (`0..=255`).
    pub const fn b(self) -> u8 {
        self.0[2]
    }

    /// Returns the alpha channel (`0..=255`).
    pub const fn a(self) -> u8 {
        self.0[3]
    }

    /// Returns the RGB byte triple `[r, g, b]` (suitable for `alacritty_terminal` RGB cells).
    pub const fn rgb_bytes(self) -> [u8; 3] {
        [self.0[0], self.0[1], self.0[2]]
    }

    /// Returns the RGBA byte quadruple `[r, g, b, a]`.
    pub const fn rgba_bytes(self) -> [u8; 4] {
        self.0
    }

    /// Returns the packed `0xRRGGBBAA` representation.
    pub const fn to_rgba_hex(self) -> u32 {
        u32::from_be_bytes(self.0)
    }

    /// Formats this color as `#rrggbb` when opaque, or `#rrggbbaa` when translucent.
    pub fn to_hex_string(self) -> String {
        let [r, g, b, a] = self.0;
        if a == 0xff {
            format!("#{r:02x}{g:02x}{b:02x}")
        } else {
            format!("#{r:02x}{g:02x}{b:02x}{a:02x}")
        }
    }

    /// Converts this color to GPUI [`Rgba`].
    #[allow(clippy::disallowed_methods)]
    pub fn to_gpui_rgba(self) -> Rgba {
        gpui::rgba(self.to_rgba_hex())
    }

    /// Converts this color to GPUI [`Hsla`].
    pub fn to_hsla(self) -> Hsla {
        Hsla::from(self.to_gpui_rgba())
    }
}

/// Complete closed set of `33` semantic UI color tokens defined in `design/atc.fig`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ColorToken {
    Canvas,
    Chrome,
    Surface,
    SurfaceRaised,
    Selection,
    Border,
    Ink,
    InkMuted,
    InkSubtle,
    Accent,
    AccentSoft,
    Success,
    SuccessSoft,
    Warning,
    WarningSoft,
    Danger,
    DangerSoft,
    TrafficRed,
    TrafficYellow,
    TrafficGreen,
    SyntaxKeyword,
    SyntaxString,
    SyntaxComment,
    SyntaxAttr,
    Hover,
    ControlHover,
    CodeInlineBg,
    CodeInlineInk,
    CodeRowCursor,
    Scrim,
    ButtonInk,
    Shadow,
    SidebarTagBg,
}

impl ColorToken {
    /// All `33` semantic UI color tokens in the order defined by `design/atc.fig`.
    pub const ALL: [Self; 33] = [
        Self::Canvas,
        Self::Chrome,
        Self::Surface,
        Self::SurfaceRaised,
        Self::Selection,
        Self::Border,
        Self::Ink,
        Self::InkMuted,
        Self::InkSubtle,
        Self::Accent,
        Self::AccentSoft,
        Self::Success,
        Self::SuccessSoft,
        Self::Warning,
        Self::WarningSoft,
        Self::Danger,
        Self::DangerSoft,
        Self::TrafficRed,
        Self::TrafficYellow,
        Self::TrafficGreen,
        Self::SyntaxKeyword,
        Self::SyntaxString,
        Self::SyntaxComment,
        Self::SyntaxAttr,
        Self::Hover,
        Self::ControlHover,
        Self::CodeInlineBg,
        Self::CodeInlineInk,
        Self::CodeRowCursor,
        Self::Scrim,
        Self::ButtonInk,
        Self::Shadow,
        Self::SidebarTagBg,
    ];

    /// Returns the canonical token name matching `design/atc.fig`.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Canvas => "Canvas",
            Self::Chrome => "Chrome",
            Self::Surface => "Surface",
            Self::SurfaceRaised => "SurfaceRaised",
            Self::Selection => "Selection",
            Self::Border => "Border",
            Self::Ink => "Ink",
            Self::InkMuted => "InkMuted",
            Self::InkSubtle => "InkSubtle",
            Self::Accent => "Accent",
            Self::AccentSoft => "AccentSoft",
            Self::Success => "Success",
            Self::SuccessSoft => "SuccessSoft",
            Self::Warning => "Warning",
            Self::WarningSoft => "WarningSoft",
            Self::Danger => "Danger",
            Self::DangerSoft => "DangerSoft",
            Self::TrafficRed => "TrafficRed",
            Self::TrafficYellow => "TrafficYellow",
            Self::TrafficGreen => "TrafficGreen",
            Self::SyntaxKeyword => "SyntaxKeyword",
            Self::SyntaxString => "SyntaxString",
            Self::SyntaxComment => "SyntaxComment",
            Self::SyntaxAttr => "SyntaxAttr",
            Self::Hover => "Hover",
            Self::ControlHover => "ControlHover",
            Self::CodeInlineBg => "CodeInlineBg",
            Self::CodeInlineInk => "CodeInlineInk",
            Self::CodeRowCursor => "CodeRowCursor",
            Self::Scrim => "Scrim",
            Self::ButtonInk => "ButtonInk",
            Self::Shadow => "Shadow",
            Self::SidebarTagBg => "SidebarTagBg",
        }
    }
}

/// Semantic UI palette containing all `33` color tokens for one ATC theme.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UiPalette {
    canvas: RgbaColor,
    chrome: RgbaColor,
    surface: RgbaColor,
    surface_raised: RgbaColor,
    selection: RgbaColor,
    border: RgbaColor,
    ink: RgbaColor,
    ink_muted: RgbaColor,
    ink_subtle: RgbaColor,
    accent: RgbaColor,
    accent_soft: RgbaColor,
    success: RgbaColor,
    success_soft: RgbaColor,
    warning: RgbaColor,
    warning_soft: RgbaColor,
    danger: RgbaColor,
    danger_soft: RgbaColor,
    traffic_red: RgbaColor,
    traffic_yellow: RgbaColor,
    traffic_green: RgbaColor,
    syntax_keyword: RgbaColor,
    syntax_string: RgbaColor,
    syntax_comment: RgbaColor,
    syntax_attr: RgbaColor,
    hover: RgbaColor,
    control_hover: RgbaColor,
    code_inline_bg: RgbaColor,
    code_inline_ink: RgbaColor,
    code_row_cursor: RgbaColor,
    scrim: RgbaColor,
    button_ink: RgbaColor,
    shadow: RgbaColor,
    sidebar_tag_bg: RgbaColor,
}

impl UiPalette {
    /// Returns the sealed [`RgbaColor`] for `token`.
    pub const fn get(&self, token: ColorToken) -> RgbaColor {
        match token {
            ColorToken::Canvas => self.canvas,
            ColorToken::Chrome => self.chrome,
            ColorToken::Surface => self.surface,
            ColorToken::SurfaceRaised => self.surface_raised,
            ColorToken::Selection => self.selection,
            ColorToken::Border => self.border,
            ColorToken::Ink => self.ink,
            ColorToken::InkMuted => self.ink_muted,
            ColorToken::InkSubtle => self.ink_subtle,
            ColorToken::Accent => self.accent,
            ColorToken::AccentSoft => self.accent_soft,
            ColorToken::Success => self.success,
            ColorToken::SuccessSoft => self.success_soft,
            ColorToken::Warning => self.warning,
            ColorToken::WarningSoft => self.warning_soft,
            ColorToken::Danger => self.danger,
            ColorToken::DangerSoft => self.danger_soft,
            ColorToken::TrafficRed => self.traffic_red,
            ColorToken::TrafficYellow => self.traffic_yellow,
            ColorToken::TrafficGreen => self.traffic_green,
            ColorToken::SyntaxKeyword => self.syntax_keyword,
            ColorToken::SyntaxString => self.syntax_string,
            ColorToken::SyntaxComment => self.syntax_comment,
            ColorToken::SyntaxAttr => self.syntax_attr,
            ColorToken::Hover => self.hover,
            ColorToken::ControlHover => self.control_hover,
            ColorToken::CodeInlineBg => self.code_inline_bg,
            ColorToken::CodeInlineInk => self.code_inline_ink,
            ColorToken::CodeRowCursor => self.code_row_cursor,
            ColorToken::Scrim => self.scrim,
            ColorToken::ButtonInk => self.button_ink,
            ColorToken::Shadow => self.shadow,
            ColorToken::SidebarTagBg => self.sidebar_tag_bg,
        }
    }

    /// Resolves `token` as a GPUI [`Hsla`] color.
    pub fn hsla(&self, token: ColorToken) -> Hsla {
        self.get(token).to_hsla()
    }

    /// Returns the modal backdrop overlay color (`Theme/Scrim` at [`SCRIM_BACKDROP_ALPHA`]).
    pub fn scrim_backdrop(&self) -> Hsla {
        self.scrim.to_hsla().alpha(SCRIM_BACKDROP_ALPHA)
    }
}

/// The `16` standard ANSI terminal palette color slots (`0..=15`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum AnsiColor {
    Black = 0,
    Red = 1,
    Green = 2,
    Yellow = 3,
    Blue = 4,
    Magenta = 5,
    Cyan = 6,
    White = 7,
    BrightBlack = 8,
    BrightRed = 9,
    BrightGreen = 10,
    BrightYellow = 11,
    BrightBlue = 12,
    BrightMagenta = 13,
    BrightCyan = 14,
    BrightWhite = 15,
}

impl AnsiColor {
    /// All `16` ANSI palette indices in canonical `0..=15` order.
    pub const ALL: [Self; 16] = [
        Self::Black,
        Self::Red,
        Self::Green,
        Self::Yellow,
        Self::Blue,
        Self::Magenta,
        Self::Cyan,
        Self::White,
        Self::BrightBlack,
        Self::BrightRed,
        Self::BrightGreen,
        Self::BrightYellow,
        Self::BrightBlue,
        Self::BrightMagenta,
        Self::BrightCyan,
        Self::BrightWhite,
    ];

    /// Returns the canonical ANSI slot index (`0..=15`).
    pub const fn index(self) -> usize {
        self as usize
    }

    /// Converts an ANSI slot index (`0..=15`) into an [`AnsiColor`].
    pub const fn from_index(index: u8) -> Option<Self> {
        match index {
            0 => Some(Self::Black),
            1 => Some(Self::Red),
            2 => Some(Self::Green),
            3 => Some(Self::Yellow),
            4 => Some(Self::Blue),
            5 => Some(Self::Magenta),
            6 => Some(Self::Cyan),
            7 => Some(Self::White),
            8 => Some(Self::BrightBlack),
            9 => Some(Self::BrightRed),
            10 => Some(Self::BrightGreen),
            11 => Some(Self::BrightYellow),
            12 => Some(Self::BrightBlue),
            13 => Some(Self::BrightMagenta),
            14 => Some(Self::BrightCyan),
            15 => Some(Self::BrightWhite),
            _ => None,
        }
    }
}

/// Ghostty-aligned terminal palette (`16` ANSI colors plus background, foreground,
/// cursor, and selection colors).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TerminalPalette {
    ansi: [RgbaColor; 16],
    background: RgbaColor,
    foreground: RgbaColor,
    cursor: RgbaColor,
    cursor_text: RgbaColor,
    selection_background: RgbaColor,
    selection_foreground: RgbaColor,
}

impl TerminalPalette {
    /// Returns the sealed [`RgbaColor`] for ANSI slot `color`.
    pub const fn ansi(&self, color: AnsiColor) -> RgbaColor {
        self.ansi[color.index()]
    }

    /// Resolves ANSI slot `color` as a GPUI [`Hsla`] color.
    pub fn ansi_hsla(&self, color: AnsiColor) -> Hsla {
        self.ansi(color).to_hsla()
    }

    /// Returns all `16` ANSI colors in canonical `0..=15` order.
    pub const fn ansi_slice(&self) -> &[RgbaColor; 16] {
        &self.ansi
    }

    /// Terminal canvas background color.
    pub const fn background(&self) -> RgbaColor {
        self.background
    }

    /// Terminal canvas background color as GPUI [`Hsla`].
    pub fn background_hsla(&self) -> Hsla {
        self.background.to_hsla()
    }

    /// Default terminal text foreground color.
    pub const fn foreground(&self) -> RgbaColor {
        self.foreground
    }

    /// Default terminal text foreground color as GPUI [`Hsla`].
    pub fn foreground_hsla(&self) -> Hsla {
        self.foreground.to_hsla()
    }

    /// Terminal cursor fill color.
    pub const fn cursor(&self) -> RgbaColor {
        self.cursor
    }

    /// Terminal cursor fill color as GPUI [`Hsla`].
    pub fn cursor_hsla(&self) -> Hsla {
        self.cursor.to_hsla()
    }

    /// Foreground color of the glyph under the terminal cursor.
    pub const fn cursor_text(&self) -> RgbaColor {
        self.cursor_text
    }

    /// Foreground color of the glyph under the terminal cursor as GPUI [`Hsla`].
    pub fn cursor_text_hsla(&self) -> Hsla {
        self.cursor_text.to_hsla()
    }

    /// Terminal text selection highlight background color.
    pub const fn selection_background(&self) -> RgbaColor {
        self.selection_background
    }

    /// Terminal text selection highlight background color as GPUI [`Hsla`].
    pub fn selection_background_hsla(&self) -> Hsla {
        self.selection_background.to_hsla()
    }

    /// Terminal text selection highlight foreground color.
    pub const fn selection_foreground(&self) -> RgbaColor {
        self.selection_foreground
    }

    /// Terminal text selection highlight foreground color as GPUI [`Hsla`].
    pub fn selection_foreground_hsla(&self) -> Hsla {
        self.selection_foreground.to_hsla()
    }

    /// Resolves any xterm `256`-color palette index (`0..=255`) into a sealed opaque [`RgbaColor`]:
    ///
    /// - `0..=15`: the theme's `16` Ghostty-aligned ANSI slots;
    /// - `16..=231`: standard `6×6×6` xterm color cube with channel levels `[0, 95, 135, 175, 215, 255]`;
    /// - `232..=255`: standard `24`-step xterm grayscale ramp (`v = 8 + 10 * (index - 232)`).
    pub const fn resolve_ansi_index(&self, index: u8) -> RgbaColor {
        const XTERM_CUBE_LEVELS: [u8; 6] = [0, 95, 135, 175, 215, 255];

        if index < 16 {
            self.ansi[index as usize]
        } else if index < 232 {
            let cube = index - 16;
            let r = XTERM_CUBE_LEVELS[(cube / 36) as usize];
            let g = XTERM_CUBE_LEVELS[((cube / 6) % 6) as usize];
            let b = XTERM_CUBE_LEVELS[(cube % 6) as usize];
            Self::resolve_truecolor(r, g, b)
        } else {
            let v = 8 + 10 * (index - 232);
            Self::resolve_truecolor(v, v, v)
        }
    }

    /// Resolves any xterm `256`-color palette index (`0..=255`) as a GPUI [`Hsla`] color.
    pub fn resolve_ansi_index_hsla(&self, index: u8) -> Hsla {
        self.resolve_ansi_index(index).to_hsla()
    }

    /// Constructs a sealed opaque (`0xff` alpha) [`RgbaColor`] from a `24`-bit truecolor RGB triple.
    pub const fn resolve_truecolor(r: u8, g: u8, b: u8) -> RgbaColor {
        RgbaColor([r, g, b, 0xff])
    }

    /// Resolves a `24`-bit truecolor RGB triple as an opaque GPUI [`Hsla`] color.
    pub fn resolve_truecolor_hsla(r: u8, g: u8, b: u8) -> Hsla {
        Self::resolve_truecolor(r, g, b).to_hsla()
    }

    /// Computes the dimmed (`SGR 2` / `Flags::DIM` / `NamedColor::Dim*`) variant of `color`,
    /// scaling each RGB channel by `2 / 3` while preserving alpha.
    pub const fn resolve_dim_color(color: RgbaColor) -> RgbaColor {
        let r = ((color.r() as u16) * 2 / 3) as u8;
        let g = ((color.g() as u16) * 2 / 3) as u8;
        let b = ((color.b() as u16) * 2 / 3) as u8;
        RgbaColor([r, g, b, color.a()])
    }
}

/// Complete ATC theme combining semantic UI tokens (`design/atc.fig`), Ghostty
/// terminal colors, and resolved [`Typography`].
///
/// Implements [`gpui::Global`] so GPUI views can read the active theme via
/// `cx.global::<Theme>()`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Theme {
    name: ThemeName,
    ghostty_name: &'static str,
    ui: UiPalette,
    terminal: TerminalPalette,
    typography: Typography,
}

impl Global for Theme {}

impl Theme {
    /// All three built-in theme identifiers in canonical order.
    pub const ALL: [ThemeName; 3] = [ThemeName::Light, ThemeName::Dimmed, ThemeName::Dark];

    /// Constructs the built-in theme for `name` with OS default typography.
    pub fn for_name(name: ThemeName) -> Self {
        Self::with_typography(name, Typography::system_defaults())
    }

    /// Constructs the complete theme from validated `[appearance]` configuration.
    pub fn from_appearance(appearance: &AppearanceConfig) -> Self {
        Self::with_typography(appearance.theme, Typography::from_appearance(appearance))
    }

    /// Constructs all three built-in themes with OS default typography.
    pub fn all_presets() -> [Self; 3] {
        [
            Self::for_name(ThemeName::Light),
            Self::for_name(ThemeName::Dimmed),
            Self::for_name(ThemeName::Dark),
        ]
    }

    /// Constructs a theme for `name` with explicit [`Typography`].
    pub fn with_typography(name: ThemeName, typography: Typography) -> Self {
        match name {
            ThemeName::Light => Self {
                name,
                ghostty_name: "GitHub Light Default",
                ui: UI_PALETTE_LIGHT,
                terminal: TERMINAL_PALETTE_LIGHT,
                typography,
            },
            ThemeName::Dimmed => Self {
                name,
                ghostty_name: "Noctis Lux",
                ui: UI_PALETTE_DIMMED,
                terminal: TERMINAL_PALETTE_DIMMED,
                typography,
            },
            ThemeName::Dark => Self {
                name,
                ghostty_name: "GitHub Dark Default",
                ui: UI_PALETTE_DARK,
                terminal: TERMINAL_PALETTE_DARK,
                typography,
            },
        }
    }

    /// Returns a copy of this theme switched to `name` while preserving its [`Typography`].
    pub fn with_name(&self, name: ThemeName) -> Self {
        Self::with_typography(name, self.typography.clone())
    }

    /// Returns the configuration identifier for this theme (`light`, `dimmed`, or `dark`).
    pub const fn name(&self) -> ThemeName {
        self.name
    }

    /// Returns the upstream Ghostty theme name aligned with this theme.
    pub const fn ghostty_name(&self) -> &'static str {
        self.ghostty_name
    }

    /// Returns the `33`-token semantic UI palette.
    pub const fn ui(&self) -> &UiPalette {
        &self.ui
    }

    /// Returns the Ghostty-aligned terminal palette.
    pub const fn terminal(&self) -> &TerminalPalette {
        &self.terminal
    }

    /// Returns the resolved UI and monospace typography configuration.
    pub const fn typography(&self) -> &Typography {
        &self.typography
    }

    /// Resolves semantic UI color `token` as a GPUI [`Hsla`] value.
    pub fn color(&self, token: ColorToken) -> Hsla {
        self.ui.hsla(token)
    }

    /// Resolves semantic UI color `token` as a sealed [`RgbaColor`].
    pub const fn color_rgba(&self, token: ColorToken) -> RgbaColor {
        self.ui.get(token)
    }

    /// Returns the modal backdrop scrim color (`Theme/Scrim` at `28%` opacity).
    pub fn scrim_backdrop(&self) -> Hsla {
        self.ui.scrim_backdrop()
    }

    /// Resolves the GPUI drop-shadow list for `elevation` under this theme.
    pub fn elevation(&self, elevation: Elevation) -> Vec<BoxShadow> {
        elevation.box_shadows(self)
    }
}

impl Default for Theme {
    fn default() -> Self {
        Self::for_name(ThemeName::default())
    }
}

// ---------------------------------------------------------------------------
// Semantic UI Palettes (derived verbatim from `design/atc.fig` Theme modes)
// ---------------------------------------------------------------------------

const UI_PALETTE_LIGHT: UiPalette = UiPalette {
    canvas: RgbaColor::from_rgb(0xffffff),
    chrome: RgbaColor::from_rgb(0xeef2f3),
    surface: RgbaColor::from_rgb(0xf5f8f8),
    surface_raised: RgbaColor::from_rgb(0xffffff),
    selection: RgbaColor::from_rgb(0xd3e8eb),
    border: RgbaColor::from_rgb(0xd4dddd),
    ink: RgbaColor::from_rgb(0x132327),
    ink_muted: RgbaColor::from_rgb(0x455a60),
    ink_subtle: RgbaColor::from_rgb(0x60757b),
    accent: RgbaColor::from_rgb(0x0076b8),
    accent_soft: RgbaColor::from_rgb(0xdff0fa),
    success: RgbaColor::from_rgb(0x187241),
    success_soft: RgbaColor::from_rgb(0xe1f3e8),
    warning: RgbaColor::from_rgb(0x8a6500),
    warning_soft: RgbaColor::from_rgb(0xfbf1d4),
    danger: RgbaColor::from_rgb(0xb8251e),
    danger_soft: RgbaColor::from_rgb(0xfce6e5),
    traffic_red: RgbaColor::from_rgb(0xff5f57),
    traffic_yellow: RgbaColor::from_rgb(0xfebc2e),
    traffic_green: RgbaColor::from_rgb(0x28c840),
    syntax_keyword: RgbaColor::from_rgb(0x668000),
    syntax_string: RgbaColor::from_rgb(0x17837b),
    syntax_comment: RgbaColor::from_rgb(0x60757b),
    syntax_attr: RgbaColor::from_rgb(0x0076b8),
    hover: RgbaColor::from_rgb(0xe3eaea),
    control_hover: RgbaColor::from_rgb(0xd5dfdf),
    code_inline_bg: RgbaColor::from_rgb(0xe6ecee),
    code_inline_ink: RgbaColor::from_rgb(0x9e2244),
    code_row_cursor: RgbaColor::from_rgb(0xebf2f4),
    scrim: RgbaColor::from_rgb(0x132327),
    button_ink: RgbaColor::from_rgb(0xffffff),
    shadow: RgbaColor::from_rgba(0x0000001f),
    sidebar_tag_bg: RgbaColor::from_rgba(0x13232721),
};

const UI_PALETTE_DIMMED: UiPalette = UiPalette {
    canvas: RgbaColor::from_rgb(0xfdf6e3),
    chrome: RgbaColor::from_rgb(0xeee8d5),
    surface: RgbaColor::from_rgb(0xf5efdc),
    surface_raised: RgbaColor::from_rgb(0xfcf8eb),
    selection: RgbaColor::from_rgb(0xd5e3df),
    border: RgbaColor::from_rgb(0xddd6c1),
    ink: RgbaColor::from_rgb(0x1a262b),
    ink_muted: RgbaColor::from_rgb(0x475a61),
    ink_subtle: RgbaColor::from_rgb(0x5e7077),
    accent: RgbaColor::from_rgb(0x1b6ca8),
    accent_soft: RgbaColor::from_rgb(0xdcebf2),
    success: RgbaColor::from_rgb(0x1e6f43),
    success_soft: RgbaColor::from_rgb(0xe2f0e4),
    warning: RgbaColor::from_rgb(0x8f6b00),
    warning_soft: RgbaColor::from_rgb(0xf6eed5),
    danger: RgbaColor::from_rgb(0xb42922),
    danger_soft: RgbaColor::from_rgb(0xf8e2df),
    traffic_red: RgbaColor::from_rgb(0xff5f57),
    traffic_yellow: RgbaColor::from_rgb(0xfebc2e),
    traffic_green: RgbaColor::from_rgb(0x28c840),
    syntax_keyword: RgbaColor::from_rgb(0x718c00),
    syntax_string: RgbaColor::from_rgb(0x2aa198),
    syntax_comment: RgbaColor::from_rgb(0x5e7077),
    syntax_attr: RgbaColor::from_rgb(0x1b6ca8),
    hover: RgbaColor::from_rgb(0xe5dfcb),
    control_hover: RgbaColor::from_rgb(0xd8d1bb),
    code_inline_bg: RgbaColor::from_rgb(0xeae3ce),
    code_inline_ink: RgbaColor::from_rgb(0x9e2847),
    code_row_cursor: RgbaColor::from_rgb(0xe6e0c8),
    scrim: RgbaColor::from_rgb(0x1a262b),
    button_ink: RgbaColor::from_rgb(0xffffff),
    shadow: RgbaColor::from_rgba(0x00000024),
    sidebar_tag_bg: RgbaColor::from_rgba(0x1a262b24),
};

const UI_PALETTE_DARK: UiPalette = UiPalette {
    canvas: RgbaColor::from_rgb(0x111519),
    chrome: RgbaColor::from_rgb(0x171c22),
    surface: RgbaColor::from_rgb(0x1d242c),
    surface_raised: RgbaColor::from_rgb(0x252e38),
    selection: RgbaColor::from_rgb(0x213744),
    border: RgbaColor::from_rgb(0x2a333e),
    ink: RgbaColor::from_rgb(0xe6edf3),
    ink_muted: RgbaColor::from_rgb(0x93a1ae),
    ink_subtle: RgbaColor::from_rgb(0x768696),
    accent: RgbaColor::from_rgb(0x4da3ff),
    accent_soft: RgbaColor::from_rgb(0x1b324a),
    success: RgbaColor::from_rgb(0x3fb950),
    success_soft: RgbaColor::from_rgb(0x162d20),
    warning: RgbaColor::from_rgb(0xd29922),
    warning_soft: RgbaColor::from_rgb(0x332814),
    danger: RgbaColor::from_rgb(0xf85149),
    danger_soft: RgbaColor::from_rgb(0x381b1e),
    traffic_red: RgbaColor::from_rgb(0xff5f57),
    traffic_yellow: RgbaColor::from_rgb(0xfebc2e),
    traffic_green: RgbaColor::from_rgb(0x28c840),
    syntax_keyword: RgbaColor::from_rgb(0xff7b72),
    syntax_string: RgbaColor::from_rgb(0xa5d6ff),
    syntax_comment: RgbaColor::from_rgb(0x6e7681),
    syntax_attr: RgbaColor::from_rgb(0x79c0ff),
    hover: RgbaColor::from_rgb(0x222b35),
    control_hover: RgbaColor::from_rgb(0x34414f),
    code_inline_bg: RgbaColor::from_rgb(0x232c36),
    code_inline_ink: RgbaColor::from_rgb(0xff8e8e),
    code_row_cursor: RgbaColor::from_rgb(0x263442),
    scrim: RgbaColor::from_rgb(0x000000),
    button_ink: RgbaColor::from_rgb(0xffffff),
    shadow: RgbaColor::from_rgba(0x00000059),
    sidebar_tag_bg: RgbaColor::from_rgba(0xe6edf326),
};

// ---------------------------------------------------------------------------
// Ghostty-Aligned Terminal Palettes (exact bundled Ghostty theme definitions)
// ---------------------------------------------------------------------------

/// Verbatim Ghostty `GitHub Light Default` palette.
const TERMINAL_PALETTE_LIGHT: TerminalPalette = TerminalPalette {
    ansi: [
        RgbaColor::from_rgb(0x24292f),
        RgbaColor::from_rgb(0xcf222e),
        RgbaColor::from_rgb(0x116329),
        RgbaColor::from_rgb(0x4d2d00),
        RgbaColor::from_rgb(0x0969da),
        RgbaColor::from_rgb(0x8250df),
        RgbaColor::from_rgb(0x1b7c83),
        RgbaColor::from_rgb(0x6e7781),
        RgbaColor::from_rgb(0x57606a),
        RgbaColor::from_rgb(0xa40e26),
        RgbaColor::from_rgb(0x1a7f37),
        RgbaColor::from_rgb(0x633c01),
        RgbaColor::from_rgb(0x218bff),
        RgbaColor::from_rgb(0xa475f9),
        RgbaColor::from_rgb(0x3192aa),
        RgbaColor::from_rgb(0x8c959f),
    ],
    background: RgbaColor::from_rgb(0xffffff),
    foreground: RgbaColor::from_rgb(0x1f2328),
    cursor: RgbaColor::from_rgb(0x0969da),
    cursor_text: RgbaColor::from_rgb(0x3c9cff),
    selection_background: RgbaColor::from_rgb(0x1f2328),
    selection_foreground: RgbaColor::from_rgb(0xffffff),
};

/// Verbatim Ghostty `Noctis Lux` palette.
const TERMINAL_PALETTE_DIMMED: TerminalPalette = TerminalPalette {
    ansi: [
        RgbaColor::from_rgb(0x003b42),
        RgbaColor::from_rgb(0xe34e1c),
        RgbaColor::from_rgb(0x00b368),
        RgbaColor::from_rgb(0xf49725),
        RgbaColor::from_rgb(0x0094f0),
        RgbaColor::from_rgb(0xff5792),
        RgbaColor::from_rgb(0x00bdd6),
        RgbaColor::from_rgb(0x8ca6a6),
        RgbaColor::from_rgb(0x004d57),
        RgbaColor::from_rgb(0xff4000),
        RgbaColor::from_rgb(0x00d17a),
        RgbaColor::from_rgb(0xff8c00),
        RgbaColor::from_rgb(0x0fa3ff),
        RgbaColor::from_rgb(0xff6b9f),
        RgbaColor::from_rgb(0x00cbe6),
        RgbaColor::from_rgb(0xbbc3c4),
    ],
    background: RgbaColor::from_rgb(0xfef8ec),
    foreground: RgbaColor::from_rgb(0x005661),
    cursor: RgbaColor::from_rgb(0x005661),
    cursor_text: RgbaColor::from_rgb(0xfef8ec),
    selection_background: RgbaColor::from_rgb(0xf4e2b8),
    selection_foreground: RgbaColor::from_rgb(0x005661),
};

/// Verbatim Ghostty `GitHub Dark Default` palette.
const TERMINAL_PALETTE_DARK: TerminalPalette = TerminalPalette {
    ansi: [
        RgbaColor::from_rgb(0x484f58),
        RgbaColor::from_rgb(0xff7b72),
        RgbaColor::from_rgb(0x3fb950),
        RgbaColor::from_rgb(0xd29922),
        RgbaColor::from_rgb(0x58a6ff),
        RgbaColor::from_rgb(0xbc8cff),
        RgbaColor::from_rgb(0x39c5cf),
        RgbaColor::from_rgb(0xb1bac4),
        RgbaColor::from_rgb(0x6e7681),
        RgbaColor::from_rgb(0xffa198),
        RgbaColor::from_rgb(0x56d364),
        RgbaColor::from_rgb(0xe3b341),
        RgbaColor::from_rgb(0x79c0ff),
        RgbaColor::from_rgb(0xd2a8ff),
        RgbaColor::from_rgb(0x56d4dd),
        RgbaColor::from_rgb(0xffffff),
    ],
    background: RgbaColor::from_rgb(0x0d1117),
    foreground: RgbaColor::from_rgb(0xe6edf3),
    cursor: RgbaColor::from_rgb(0x2f81f7),
    cursor_text: RgbaColor::from_rgb(0x6fc1ff),
    selection_background: RgbaColor::from_rgb(0xe6edf3),
    selection_foreground: RgbaColor::from_rgb(0x0d1117),
};

#[cfg(test)]
mod tests {
    use {super::*, std::collections::HashSet};

    #[test]
    fn theme_lookup_is_deterministic_and_aligned_with_ghostty_names() {
        assert_eq!(Theme::default().name(), ThemeName::Dimmed);
        assert_eq!(
            Theme::for_name(ThemeName::Light).ghostty_name(),
            "GitHub Light Default"
        );
        assert_eq!(
            Theme::for_name(ThemeName::Dimmed).ghostty_name(),
            "Noctis Lux"
        );
        assert_eq!(
            Theme::for_name(ThemeName::Dark).ghostty_name(),
            "GitHub Dark Default"
        );

        for name in Theme::ALL {
            assert_eq!(Theme::for_name(name), Theme::for_name(name));
        }

        let presets = Theme::all_presets();
        assert_eq!(presets.len(), 3);
        assert_ne!(
            presets[0].color_rgba(ColorToken::Canvas),
            presets[1].color_rgba(ColorToken::Canvas)
        );
        assert_ne!(
            presets[1].color_rgba(ColorToken::Canvas),
            presets[2].color_rgba(ColorToken::Canvas)
        );
        assert_ne!(
            presets[0].color_rgba(ColorToken::Ink),
            presets[2].color_rgba(ColorToken::Ink)
        );
    }

    #[test]
    fn ui_palettes_match_exact_design_fig_hex_and_alpha_tokens() {
        assert_eq!(ColorToken::ALL.len(), 33);

        let light = Theme::for_name(ThemeName::Light);
        assert_eq!(
            light.color_rgba(ColorToken::Canvas).to_rgba_hex(),
            0xff_ff_ff_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::Chrome).to_rgba_hex(),
            0xee_f2_f3_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::Surface).to_rgba_hex(),
            0xf5_f8_f8_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::SurfaceRaised).to_rgba_hex(),
            0xff_ff_ff_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::Selection).to_rgba_hex(),
            0xd3_e8_eb_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::Border).to_rgba_hex(),
            0xd4_dd_dd_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::Ink).to_rgba_hex(),
            0x13_23_27_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::InkMuted).to_rgba_hex(),
            0x45_5a_60_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::InkSubtle).to_rgba_hex(),
            0x60_75_7b_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::Accent).to_rgba_hex(),
            0x00_76_b8_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::AccentSoft).to_rgba_hex(),
            0xdf_f0_fa_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::Success).to_rgba_hex(),
            0x18_72_41_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::SuccessSoft).to_rgba_hex(),
            0xe1_f3_e8_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::Warning).to_rgba_hex(),
            0x8a_65_00_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::WarningSoft).to_rgba_hex(),
            0xfb_f1_d4_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::Danger).to_rgba_hex(),
            0xb8_25_1e_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::DangerSoft).to_rgba_hex(),
            0xfc_e6_e5_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::TrafficRed).to_rgba_hex(),
            0xff_5f_57_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::TrafficYellow).to_rgba_hex(),
            0xfe_bc_2e_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::TrafficGreen).to_rgba_hex(),
            0x28_c8_40_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::SyntaxKeyword).to_rgba_hex(),
            0x66_80_00_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::SyntaxString).to_rgba_hex(),
            0x17_83_7b_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::SyntaxComment).to_rgba_hex(),
            0x60_75_7b_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::SyntaxAttr).to_rgba_hex(),
            0x00_76_b8_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::Hover).to_rgba_hex(),
            0xe3_ea_ea_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::ControlHover).to_rgba_hex(),
            0xd5_df_df_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::CodeInlineBg).to_rgba_hex(),
            0xe6_ec_ee_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::CodeInlineInk).to_rgba_hex(),
            0x9e_22_44_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::CodeRowCursor).to_rgba_hex(),
            0xeb_f2_f4_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::Scrim).to_rgba_hex(),
            0x13_23_27_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::ButtonInk).to_rgba_hex(),
            0xff_ff_ff_ff
        );
        assert_eq!(
            light.color_rgba(ColorToken::Shadow).to_rgba_hex(),
            0x00_00_00_1f
        );
        assert_eq!(
            light.color_rgba(ColorToken::SidebarTagBg).to_rgba_hex(),
            0x13_23_27_21
        );

        let dimmed = Theme::for_name(ThemeName::Dimmed);
        assert_eq!(
            dimmed.color_rgba(ColorToken::Canvas).to_rgba_hex(),
            0xfd_f6_e3_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::Chrome).to_rgba_hex(),
            0xee_e8_d5_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::Surface).to_rgba_hex(),
            0xf5_ef_dc_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::SurfaceRaised).to_rgba_hex(),
            0xfc_f8_eb_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::Selection).to_rgba_hex(),
            0xd5_e3_df_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::Border).to_rgba_hex(),
            0xdd_d6_c1_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::Ink).to_rgba_hex(),
            0x1a_26_2b_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::InkMuted).to_rgba_hex(),
            0x47_5a_61_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::InkSubtle).to_rgba_hex(),
            0x5e_70_77_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::Accent).to_rgba_hex(),
            0x1b_6c_a8_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::AccentSoft).to_rgba_hex(),
            0xdc_eb_f2_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::Success).to_rgba_hex(),
            0x1e_6f_43_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::SuccessSoft).to_rgba_hex(),
            0xe2_f0_e4_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::Warning).to_rgba_hex(),
            0x8f_6b_00_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::WarningSoft).to_rgba_hex(),
            0xf6_ee_d5_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::Danger).to_rgba_hex(),
            0xb4_29_22_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::DangerSoft).to_rgba_hex(),
            0xf8_e2_df_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::TrafficRed).to_rgba_hex(),
            0xff_5f_57_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::TrafficYellow).to_rgba_hex(),
            0xfe_bc_2e_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::TrafficGreen).to_rgba_hex(),
            0x28_c8_40_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::SyntaxKeyword).to_rgba_hex(),
            0x71_8c_00_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::SyntaxString).to_rgba_hex(),
            0x2a_a1_98_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::SyntaxComment).to_rgba_hex(),
            0x5e_70_77_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::SyntaxAttr).to_rgba_hex(),
            0x1b_6c_a8_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::Hover).to_rgba_hex(),
            0xe5_df_cb_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::ControlHover).to_rgba_hex(),
            0xd8_d1_bb_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::CodeInlineBg).to_rgba_hex(),
            0xea_e3_ce_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::CodeInlineInk).to_rgba_hex(),
            0x9e_28_47_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::CodeRowCursor).to_rgba_hex(),
            0xe6_e0_c8_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::Scrim).to_rgba_hex(),
            0x1a_26_2b_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::ButtonInk).to_rgba_hex(),
            0xff_ff_ff_ff
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::Shadow).to_rgba_hex(),
            0x00_00_00_24
        );
        assert_eq!(
            dimmed.color_rgba(ColorToken::SidebarTagBg).to_rgba_hex(),
            0x1a_26_2b_24
        );

        let dark = Theme::for_name(ThemeName::Dark);
        assert_eq!(
            dark.color_rgba(ColorToken::Canvas).to_rgba_hex(),
            0x11_15_19_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::Chrome).to_rgba_hex(),
            0x17_1c_22_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::Surface).to_rgba_hex(),
            0x1d_24_2c_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::SurfaceRaised).to_rgba_hex(),
            0x25_2e_38_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::Selection).to_rgba_hex(),
            0x21_37_44_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::Border).to_rgba_hex(),
            0x2a_33_3e_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::Ink).to_rgba_hex(),
            0xe6_ed_f3_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::InkMuted).to_rgba_hex(),
            0x93_a1_ae_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::InkSubtle).to_rgba_hex(),
            0x76_86_96_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::Accent).to_rgba_hex(),
            0x4d_a3_ff_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::AccentSoft).to_rgba_hex(),
            0x1b_32_4a_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::Success).to_rgba_hex(),
            0x3f_b9_50_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::SuccessSoft).to_rgba_hex(),
            0x16_2d_20_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::Warning).to_rgba_hex(),
            0xd2_99_22_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::WarningSoft).to_rgba_hex(),
            0x33_28_14_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::Danger).to_rgba_hex(),
            0xf8_51_49_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::DangerSoft).to_rgba_hex(),
            0x38_1b_1e_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::TrafficRed).to_rgba_hex(),
            0xff_5f_57_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::TrafficYellow).to_rgba_hex(),
            0xfe_bc_2e_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::TrafficGreen).to_rgba_hex(),
            0x28_c8_40_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::SyntaxKeyword).to_rgba_hex(),
            0xff_7b_72_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::SyntaxString).to_rgba_hex(),
            0xa5_d6_ff_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::SyntaxComment).to_rgba_hex(),
            0x6e_76_81_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::SyntaxAttr).to_rgba_hex(),
            0x79_c0_ff_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::Hover).to_rgba_hex(),
            0x22_2b_35_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::ControlHover).to_rgba_hex(),
            0x34_41_4f_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::CodeInlineBg).to_rgba_hex(),
            0x23_2c_36_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::CodeInlineInk).to_rgba_hex(),
            0xff_8e_8e_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::CodeRowCursor).to_rgba_hex(),
            0x26_34_42_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::Scrim).to_rgba_hex(),
            0x00_00_00_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::ButtonInk).to_rgba_hex(),
            0xff_ff_ff_ff
        );
        assert_eq!(
            dark.color_rgba(ColorToken::Shadow).to_rgba_hex(),
            0x00_00_00_59
        );
        assert_eq!(
            dark.color_rgba(ColorToken::SidebarTagBg).to_rgba_hex(),
            0xe6_ed_f3_26
        );

        for theme in Theme::all_presets() {
            for token in ColorToken::ALL {
                let rgba = theme.color_rgba(token);
                let hsla = theme.color(token);
                let round_tripped = Rgba::from(hsla);
                assert!(hsla.a > 0.0, "token {token:?} must have non-zero alpha");
                assert_eq!(rgba.rgba_bytes(), [rgba.r(), rgba.g(), rgba.b(), rgba.a()]);
                assert_eq!(rgba.rgb_bytes(), [rgba.r(), rgba.g(), rgba.b()]);
                assert!(
                    (round_tripped.r * 255.0 - f32::from(rgba.r())).abs() <= 1.0
                        && (round_tripped.g * 255.0 - f32::from(rgba.g())).abs() <= 1.0
                        && (round_tripped.b * 255.0 - f32::from(rgba.b())).abs() <= 1.0
                        && (round_tripped.a * 255.0 - f32::from(rgba.a())).abs() <= 1.0,
                    "HSLA round-trip drifted for {token:?} in {:?}",
                    theme.name()
                );
                match token {
                    ColorToken::Shadow | ColorToken::SidebarTagBg => {
                        assert!(rgba.a() < 0xff, "{token:?} must be translucent");
                    },
                    _ => assert_eq!(rgba.a(), 0xff, "{token:?} must be opaque"),
                }
            }
            assert!((theme.scrim_backdrop().a - SCRIM_BACKDROP_ALPHA).abs() < 1e-6);
        }
    }

    #[test]
    fn terminal_palettes_match_verbatim_ghostty_definitions() {
        let light = Theme::for_name(ThemeName::Light);
        let light_expected_ansi: [u32; 16] = [
            0x24_29_2f_ff,
            0xcf_22_2e_ff,
            0x11_63_29_ff,
            0x4d_2d_00_ff,
            0x09_69_da_ff,
            0x82_50_df_ff,
            0x1b_7c_83_ff,
            0x6e_77_81_ff,
            0x57_60_6a_ff,
            0xa4_0e_26_ff,
            0x1a_7f_37_ff,
            0x63_3c_01_ff,
            0x21_8b_ff_ff,
            0xa4_75_f9_ff,
            0x31_92_aa_ff,
            0x8c_95_9f_ff,
        ];
        assert_eq!(
            light.terminal().ansi_slice().map(RgbaColor::to_rgba_hex),
            light_expected_ansi
        );
        assert_eq!(light.terminal().background().to_rgba_hex(), 0xff_ff_ff_ff);
        assert_eq!(light.terminal().foreground().to_rgba_hex(), 0x1f_23_28_ff);
        assert_eq!(light.terminal().cursor().to_rgba_hex(), 0x09_69_da_ff);
        assert_eq!(light.terminal().cursor_text().to_rgba_hex(), 0x3c_9c_ff_ff);
        assert_eq!(
            light.terminal().selection_background().to_rgba_hex(),
            0x1f_23_28_ff
        );
        assert_eq!(
            light.terminal().selection_foreground().to_rgba_hex(),
            0xff_ff_ff_ff
        );

        let dimmed = Theme::for_name(ThemeName::Dimmed);
        let dimmed_expected_ansi: [u32; 16] = [
            0x00_3b_42_ff,
            0xe3_4e_1c_ff,
            0x00_b3_68_ff,
            0xf4_97_25_ff,
            0x00_94_f0_ff,
            0xff_57_92_ff,
            0x00_bd_d6_ff,
            0x8c_a6_a6_ff,
            0x00_4d_57_ff,
            0xff_40_00_ff,
            0x00_d1_7a_ff,
            0xff_8c_00_ff,
            0x0f_a3_ff_ff,
            0xff_6b_9f_ff,
            0x00_cb_e6_ff,
            0xbb_c3_c4_ff,
        ];
        assert_eq!(
            dimmed.terminal().ansi_slice().map(RgbaColor::to_rgba_hex),
            dimmed_expected_ansi
        );
        assert_eq!(dimmed.terminal().background().to_rgba_hex(), 0xfe_f8_ec_ff);
        assert_eq!(dimmed.terminal().foreground().to_rgba_hex(), 0x00_56_61_ff);
        assert_eq!(dimmed.terminal().cursor().to_rgba_hex(), 0x00_56_61_ff);
        assert_eq!(dimmed.terminal().cursor_text().to_rgba_hex(), 0xfe_f8_ec_ff);
        assert_eq!(
            dimmed.terminal().selection_background().to_rgba_hex(),
            0xf4_e2_b8_ff
        );
        assert_eq!(
            dimmed.terminal().selection_foreground().to_rgba_hex(),
            0x00_56_61_ff
        );

        let dark = Theme::for_name(ThemeName::Dark);
        let dark_expected_ansi: [u32; 16] = [
            0x48_4f_58_ff,
            0xff_7b_72_ff,
            0x3f_b9_50_ff,
            0xd2_99_22_ff,
            0x58_a6_ff_ff,
            0xbc_8c_ff_ff,
            0x39_c5_cf_ff,
            0xb1_ba_c4_ff,
            0x6e_76_81_ff,
            0xff_a1_98_ff,
            0x56_d3_64_ff,
            0xe3_b3_41_ff,
            0x79_c0_ff_ff,
            0xd2_a8_ff_ff,
            0x56_d4_dd_ff,
            0xff_ff_ff_ff,
        ];
        assert_eq!(
            dark.terminal().ansi_slice().map(RgbaColor::to_rgba_hex),
            dark_expected_ansi
        );
        assert_eq!(dark.terminal().background().to_rgba_hex(), 0x0d_11_17_ff);
        assert_eq!(dark.terminal().foreground().to_rgba_hex(), 0xe6_ed_f3_ff);
        assert_eq!(dark.terminal().cursor().to_rgba_hex(), 0x2f_81_f7_ff);
        assert_eq!(dark.terminal().cursor_text().to_rgba_hex(), 0x6f_c1_ff_ff);
        assert_eq!(
            dark.terminal().selection_background().to_rgba_hex(),
            0xe6_ed_f3_ff
        );
        assert_eq!(
            dark.terminal().selection_foreground().to_rgba_hex(),
            0x0d_11_17_ff
        );

        for theme in Theme::all_presets() {
            let unique: HashSet<[u8; 3]> = AnsiColor::ALL
                .iter()
                .map(|slot| theme.terminal().ansi(*slot).rgb_bytes())
                .collect();
            assert_eq!(
                unique.len(),
                16,
                "all 16 ANSI colors in {} must be distinct",
                theme.ghostty_name()
            );
            assert_ne!(
                theme.terminal().background(),
                theme.terminal().foreground(),
                "terminal foreground and background must differ"
            );
        }
    }

    #[test]
    fn ansi_color_index_round_trips_over_0_to_15() {
        for (idx, color) in AnsiColor::ALL.iter().enumerate() {
            assert_eq!(color.index(), idx);
            assert_eq!(AnsiColor::from_index(idx as u8), Some(*color));
        }
        assert_eq!(AnsiColor::from_index(16), None);
        assert_eq!(AnsiColor::from_index(u8::MAX), None);
    }

    #[test]
    fn with_name_preserves_typography_and_color_formatting_is_canonical()
    -> Result<(), Box<dyn core::error::Error>> {
        use crate::config::{AppearanceConfig, FontFamilyName};

        let appearance = AppearanceConfig {
            theme: ThemeName::Light,
            ui_font: Some(FontFamilyName::try_new("Inter")?),
            mono_font: Some(FontFamilyName::try_new("JetBrains Mono")?),
        };
        let light = Theme::from_appearance(&appearance);
        let dark = light.with_name(ThemeName::Dark);

        assert_eq!(dark.name(), ThemeName::Dark);
        assert_eq!(dark.typography(), light.typography());
        assert_eq!(
            dark.color_rgba(ColorToken::Canvas),
            Theme::for_name(ThemeName::Dark).color_rgba(ColorToken::Canvas)
        );

        assert_eq!(
            light.color_rgba(ColorToken::Canvas).to_hex_string(),
            "#ffffff"
        );
        assert_eq!(
            light.color_rgba(ColorToken::Shadow).to_hex_string(),
            "#0000001f"
        );

        let mut names = HashSet::with_capacity(ColorToken::ALL.len());
        for token in ColorToken::ALL {
            assert!(!token.name().is_empty());
            assert!(names.insert(token.name()), "duplicate ColorToken name");
        }
        Ok(())
    }

    #[test]
    fn resolve_ansi_index_covers_16_ansi_216_cube_and_24_grayscale_across_all_themes() {
        for theme in Theme::all_presets() {
            let palette = theme.terminal();

            // 0..=15 match the theme's 16 Ghostty-aligned ANSI slots verbatim.
            for idx in 0u8..16 {
                let slot = AnsiColor::from_index(idx);
                assert!(slot.is_some());
                if let Some(slot) = slot {
                    assert_eq!(palette.resolve_ansi_index(idx), palette.ansi(slot));
                    assert_eq!(
                        palette.resolve_ansi_index_hsla(idx),
                        palette.ansi_hsla(slot)
                    );
                }
            }

            // Standard 6x6x6 xterm color cube corners and midpoints.
            let cube_cases: [(u8, [u8; 4]); 8] = [
                (16, [0, 0, 0, 0xff]),
                (21, [0, 0, 255, 0xff]),
                (46, [0, 255, 0, 0xff]),
                (51, [0, 255, 255, 0xff]),
                (145, [175, 175, 175, 0xff]),
                (196, [255, 0, 0, 0xff]),
                (226, [255, 255, 0, 0xff]),
                (231, [255, 255, 255, 0xff]),
            ];
            for (idx, expected) in cube_cases {
                let color = palette.resolve_ansi_index(idx);
                assert_eq!(color.rgba_bytes(), expected, "cube index {idx}");
                assert_eq!(palette.resolve_ansi_index_hsla(idx), color.to_hsla());
            }

            // Standard 24-step xterm grayscale ramp (232 -> 8, 255 -> 238, step +10).
            assert_eq!(palette.resolve_ansi_index(232).rgba_bytes(), [
                8, 8, 8, 0xff
            ]);
            assert_eq!(palette.resolve_ansi_index(255).rgba_bytes(), [
                238, 238, 238, 0xff
            ]);
            for idx in 232u8..=255 {
                let expected_v = 8 + 10 * (idx - 232);
                let color = palette.resolve_ansi_index(idx);
                assert_eq!(
                    color.rgba_bytes(),
                    [expected_v, expected_v, expected_v, 0xff],
                    "grayscale index {idx}"
                );
                assert_eq!(palette.resolve_ansi_index_hsla(idx), color.to_hsla());
            }
        }
    }

    #[test]
    fn resolve_truecolor_and_resolve_dim_color_preserve_invariants_across_all_themes() {
        let tc = TerminalPalette::resolve_truecolor(0x12, 0x34, 0x56);
        assert_eq!(tc.rgba_bytes(), [0x12, 0x34, 0x56, 0xff]);
        assert_eq!(
            TerminalPalette::resolve_truecolor_hsla(0x12, 0x34, 0x56),
            tc.to_hsla()
        );

        assert_eq!(
            TerminalPalette::resolve_dim_color(TerminalPalette::resolve_truecolor(0, 0, 0))
                .rgba_bytes(),
            [0, 0, 0, 0xff]
        );
        assert_eq!(
            TerminalPalette::resolve_dim_color(TerminalPalette::resolve_truecolor(255, 255, 255))
                .rgba_bytes(),
            [170, 170, 170, 0xff]
        );
        assert_eq!(
            TerminalPalette::resolve_dim_color(TerminalPalette::resolve_truecolor(150, 90, 30))
                .rgba_bytes(),
            [100, 60, 20, 0xff]
        );

        // Alpha is preserved on translucent colors and RGB channels strictly scale by 2/3.
        for theme in Theme::all_presets() {
            let translucent = theme.color_rgba(ColorToken::SidebarTagBg);
            let dimmed_translucent = TerminalPalette::resolve_dim_color(translucent);
            assert_eq!(dimmed_translucent.a(), translucent.a());
            assert_eq!(
                dimmed_translucent.r(),
                ((u16::from(translucent.r()) * 2) / 3) as u8
            );

            for slot in AnsiColor::ALL {
                let base = theme.terminal().ansi(slot);
                let dimmed = TerminalPalette::resolve_dim_color(base);
                assert_eq!(dimmed.a(), 0xff);
                assert!(dimmed.r() <= base.r());
                assert!(dimmed.g() <= base.g());
                assert!(dimmed.b() <= base.b());
                assert_eq!(dimmed.r(), ((u16::from(base.r()) * 2) / 3) as u8);
                assert_eq!(dimmed.g(), ((u16::from(base.g()) * 2) / 3) as u8);
                assert_eq!(dimmed.b(), ((u16::from(base.b()) * 2) / 3) as u8);
            }
        }
    }
}
