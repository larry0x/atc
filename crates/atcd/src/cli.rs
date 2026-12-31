use clap::{Args, Parser, Subcommand};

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
}

/// Arguments carrying a serialized JSON launch specification for internal holder subcommands.
#[derive(Clone, Debug, PartialEq, Eq, Args)]
pub struct SpecJsonArgs {
    /// Serialized JSON launch specification.
    #[arg(long = "spec-json")]
    pub spec_json: String,
}

/// Parses process arguments and dispatches the selected `atcd` subcommand.
pub fn dispatch_cli_command() {
    let parsed = AtcdCli::parse();
    match parsed.into_command() {
        AtcdCommand::PtyChildExec(args) => {
            if let Err(err) = crate::pty_holder::run_pty_child_exec_from_json(&args.spec_json) {
                eprintln!("atcd pty-child-exec error: {err}");
                std::process::exit(127);
            }
        },
        AtcdCommand::PtyHolder(args) => {
            if let Err(err) = crate::pty_holder::run_pty_holder_from_spec_json(&args.spec_json) {
                eprintln!("atcd pty-holder error: {err}");
                std::process::exit(1);
            }
        },
        AtcdCommand::Serve => {
            // TODO(PR 2.7): wire async `atcd serve` coordinator runtime.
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

        // User-facing help mentions `serve` while hiding internal subprocess commands.
        let mut cmd = AtcdCli::command();
        let help_text = cmd.render_help().to_string();
        assert!(help_text.contains("serve"));
        assert!(!help_text.contains("pty-holder"));
        assert!(!help_text.contains("pty-child-exec"));

        // Unknown subcommands or missing required `--spec-json` flags are rejected.
        assert!(AtcdCli::try_parse_from(["atcd", "unknown-subcommand"]).is_err());
        assert!(AtcdCli::try_parse_from(["atcd", "pty-holder"]).is_err());
        assert!(AtcdCli::try_parse_from(["atcd", "pty-child-exec"]).is_err());
    }
}
