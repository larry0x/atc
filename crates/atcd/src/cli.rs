use {
    crate::error::DaemonError,
    clap::{Args, Parser, Subcommand},
    std::process::ExitCode,
};

/// CLI flag carrying the serialized JSON launch specification passed to internal holder subcommands.
pub const SPEC_JSON_FLAG: &str = "--spec-json";

/// Headless ATC (Agent Traffic Control) session daemon and detached holder entrypoint.
#[derive(Clone, Debug, PartialEq, Eq, Parser)]
#[command(name = "atcd", version, about)]
pub struct AtcdCli {
    #[command(subcommand)]
    pub command: Option<AtcdCommand>,
}

impl AtcdCli {
    /// Resolves the active command, defaulting to [`AtcdCommand::Serve`] when omitted.
    pub fn into_command(self) -> AtcdCommand {
        self.command.unwrap_or(AtcdCommand::Serve)
    }
}

/// Subcommands supported by the `atcd` binary.
#[derive(Clone, Debug, PartialEq, Eq, Subcommand)]
pub enum AtcdCommand {
    /// Run the `atcd` coordinator daemon (default when no subcommand is provided).
    Serve,

    /// Internal detached POSIX PTY holder subprocess for one open Terminal tab.
    #[command(hide = true)]
    PtyHolder(SpecJsonArgs),

    /// Internal child-shell session and controlling-terminal trampoline invoked by `pty-holder`.
    #[command(hide = true)]
    PtyChildExec(SpecJsonArgs),

    /// Internal detached ACP stdio holder subprocess for one open Agent tab.
    #[command(hide = true)]
    AcpHolder(SpecJsonArgs),

    /// Internal harness session trampoline invoked by `acp-holder`.
    #[command(hide = true)]
    AcpChildExec(SpecJsonArgs),
}

/// Arguments carrying a serialized JSON launch specification for internal holder subcommands.
#[derive(Clone, Debug, PartialEq, Eq, Args)]
pub struct SpecJsonArgs {
    /// Serialized JSON launch specification.
    #[arg(long = "spec-json")]
    pub spec_json: String,
}

/// Executes a parsed [`AtcdCommand`], returning typed [`DaemonError`] on failure.
pub fn run_cli_command(command: AtcdCommand) -> Result<(), DaemonError> {
    match command {
        AtcdCommand::PtyChildExec(args) => {
            crate::terminal::holder::run_pty_child_exec_from_json(&args.spec_json)
        },
        AtcdCommand::PtyHolder(args) => {
            crate::terminal::holder::run_pty_holder_from_spec_json(&args.spec_json)
        },
        AtcdCommand::AcpChildExec(args) => {
            crate::acp::holder::run_acp_child_exec_from_json(&args.spec_json)
        },
        AtcdCommand::AcpHolder(args) => {
            crate::acp::holder::run_acp_holder_from_spec_json(&args.spec_json)
        },
        AtcdCommand::Serve => crate::serve::run_serve_cli(),
    }
}

/// Parses process arguments, executes the selected command, prints any failure via `Display`
/// to `stderr`, and returns an [`ExitCode`] so destructors run cleanly.
pub fn dispatch_cli_command() -> ExitCode {
    dispatch_parsed_command(AtcdCli::parse().into_command())
}

fn dispatch_parsed_command(command: AtcdCommand) -> ExitCode {
    let (label, failure_code) = match &command {
        AtcdCommand::PtyChildExec(_) => ("pty-child-exec", ExitCode::from(127)),
        AtcdCommand::PtyHolder(_) => ("pty-holder", ExitCode::FAILURE),
        AtcdCommand::AcpChildExec(_) => ("acp-child-exec", ExitCode::from(127)),
        AtcdCommand::AcpHolder(_) => ("acp-holder", ExitCode::FAILURE),
        AtcdCommand::Serve => ("serve", ExitCode::FAILURE),
    };
    match run_cli_command(command) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("atcd {label} error: {err}");
            failure_code
        },
    }
}

#[cfg(test)]
mod tests {
    use {super::*, clap::CommandFactory};

    #[test]
    fn clap_command_structure_and_subcommand_parsing_are_valid() {
        AtcdCli::command().debug_assert();

        // Omitting subcommand defaults to `Serve`, matching explicit `atcd serve`.
        let default_cli = AtcdCli::try_parse_from(["atcd"]).expect("bare `atcd` must parse");
        assert_eq!(default_cli.into_command(), AtcdCommand::Serve);

        let explicit_serve =
            AtcdCli::try_parse_from(["atcd", "serve"]).expect("`atcd serve` must parse");
        assert_eq!(explicit_serve.into_command(), AtcdCommand::Serve);

        // Internal subcommands parse `SPEC_JSON_FLAG` (`--spec-json`) values cleanly.
        let holder = AtcdCli::try_parse_from(["atcd", "pty-holder", SPEC_JSON_FLAG, "{\"ok\":1}"])
            .expect("`atcd pty-holder --spec-json` must parse");
        assert_eq!(
            holder.into_command(),
            AtcdCommand::PtyHolder(SpecJsonArgs {
                spec_json: "{\"ok\":1}".to_owned(),
            })
        );

        let child_exec = AtcdCli::try_parse_from([
            "atcd",
            "pty-child-exec",
            SPEC_JSON_FLAG,
            "{\"program\":\"/bin/sh\"}",
        ])
        .expect("`atcd pty-child-exec --spec-json` must parse");
        assert_eq!(
            child_exec.into_command(),
            AtcdCommand::PtyChildExec(SpecJsonArgs {
                spec_json: "{\"program\":\"/bin/sh\"}".to_owned(),
            })
        );

        let acp_holder =
            AtcdCli::try_parse_from(["atcd", "acp-holder", SPEC_JSON_FLAG, "{\"ok\":1}"])
                .expect("`atcd acp-holder --spec-json` must parse");
        assert_eq!(
            acp_holder.into_command(),
            AtcdCommand::AcpHolder(SpecJsonArgs {
                spec_json: "{\"ok\":1}".to_owned(),
            })
        );

        let acp_child_exec = AtcdCli::try_parse_from([
            "atcd",
            "acp-child-exec",
            SPEC_JSON_FLAG,
            "{\"program\":\"/bin/sh\"}",
        ])
        .expect("`atcd acp-child-exec --spec-json` must parse");
        assert_eq!(
            acp_child_exec.into_command(),
            AtcdCommand::AcpChildExec(SpecJsonArgs {
                spec_json: "{\"program\":\"/bin/sh\"}".to_owned(),
            })
        );

        // User-facing help mentions `serve` while hiding internal subprocess commands.
        let mut cmd = AtcdCli::command();
        let help_text = cmd.render_help().to_string();
        assert!(help_text.contains("serve"));
        assert!(!help_text.contains("pty-holder"));
        assert!(!help_text.contains("pty-child-exec"));
        assert!(!help_text.contains("acp-holder"));
        assert!(!help_text.contains("acp-child-exec"));

        // Unknown subcommands or missing required `--spec-json` flags are rejected.
        assert!(AtcdCli::try_parse_from(["atcd", "unknown-subcommand"]).is_err());
        assert!(AtcdCli::try_parse_from(["atcd", "pty-holder"]).is_err());
        assert!(AtcdCli::try_parse_from(["atcd", "pty-child-exec"]).is_err());
        assert!(AtcdCli::try_parse_from(["atcd", "acp-holder"]).is_err());
        assert!(AtcdCli::try_parse_from(["atcd", "acp-child-exec"]).is_err());
    }

    #[test]
    fn dispatch_returns_typed_exit_codes_for_subcommand_errors() {
        assert_eq!(
            dispatch_parsed_command(AtcdCommand::PtyChildExec(SpecJsonArgs {
                spec_json: "not-json".to_owned(),
            })),
            ExitCode::from(127)
        );
        assert_eq!(
            dispatch_parsed_command(AtcdCommand::PtyHolder(SpecJsonArgs {
                spec_json: "not-json".to_owned(),
            })),
            ExitCode::FAILURE
        );
        assert_eq!(
            dispatch_parsed_command(AtcdCommand::AcpChildExec(SpecJsonArgs {
                spec_json: "not-json".to_owned(),
            })),
            ExitCode::from(127)
        );
        assert_eq!(
            dispatch_parsed_command(AtcdCommand::AcpHolder(SpecJsonArgs {
                spec_json: "not-json".to_owned(),
            })),
            ExitCode::FAILURE
        );
    }
}
