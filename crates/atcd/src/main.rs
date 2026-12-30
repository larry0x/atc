#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

fn main() {
    // FIXME(PR 2.4): wire `atcd serve` and `atcd pty-holder` CLI entrypoint onto `atcd` library modules.
}
