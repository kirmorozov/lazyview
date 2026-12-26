//! The command-line spellings accepted by the `lazyview` binary.
//!
//! Keep this list next to the parser: it is also the input of the outer-interface contract test,
//! so adding an alias is a visible, reviewed change rather than an undocumented parser edit.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CliAction {
    Run,
    Setup,
    Healthcheck,
    Version,
    Help,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CliItem {
    pub name: &'static str,
    pub kind: &'static str,
    pub action: CliAction,
    pub detail: &'static str,
}

/// Every accepted first argument. No argument is the same operation as `run` and is represented
/// by that item's `default` detail.
pub const CLI: &[CliItem] = &[
    CliItem {
        name: "run",
        kind: "command",
        action: CliAction::Run,
        detail: "default",
    },
    CliItem {
        name: "setup",
        kind: "command",
        action: CliAction::Setup,
        detail: "setup-and-migrate",
    },
    CliItem {
        name: "healthcheck",
        kind: "command",
        action: CliAction::Healthcheck,
        detail: "probe-healthz",
    },
    CliItem {
        name: "--version",
        kind: "flag",
        action: CliAction::Version,
        detail: "print-version",
    },
    CliItem {
        name: "-V",
        kind: "flag",
        action: CliAction::Version,
        detail: "alias-of:--version",
    },
    CliItem {
        name: "version",
        kind: "flag",
        action: CliAction::Version,
        detail: "alias-of:--version",
    },
    CliItem {
        name: "--help",
        kind: "flag",
        action: CliAction::Help,
        detail: "print-help",
    },
    CliItem {
        name: "-h",
        kind: "flag",
        action: CliAction::Help,
        detail: "alias-of:--help",
    },
    CliItem {
        name: "help",
        kind: "flag",
        action: CliAction::Help,
        detail: "alias-of:--help",
    },
];

/// Parse the first argument without starting logging, configuration, or a server.
pub fn parse(arg: Option<&str>) -> Result<CliAction, String> {
    let Some(arg) = arg else {
        return Ok(CliAction::Run);
    };
    CLI.iter()
        .find(|item| item.name == arg)
        .map(|item| item.action)
        .ok_or_else(|| arg.to_string())
}
