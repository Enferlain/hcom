//! Tool-specific behavior for managed sandbox sessions.

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[cfg(target_os = "linux")]
use crate::launcher::{LaunchParams, LaunchTool};
use crate::tool::Tool;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum GuestTool {
    #[default]
    Claude,
    OpenCode,
    Codex,
    Omp,
    Hermes,
}

impl GuestTool {
    pub(crate) fn from_tool(tool: Tool) -> Result<Self> {
        match tool {
            Tool::Claude => Ok(Self::Claude),
            Tool::OpenCode => Ok(Self::OpenCode),
            Tool::Codex => Ok(Self::Codex),
            Tool::Omp => Ok(Self::Omp),
            Tool::Hermes => Ok(Self::Hermes),
            _ => {
                anyhow::bail!(
                    "sandbox launch currently supports Claude Code, OpenCode, Codex, OMP, and Hermes"
                )
            }
        }
    }

    #[cfg(target_os = "linux")]
    pub(super) fn is_claude(&self) -> bool {
        *self == Self::Claude
    }

    pub(crate) fn tool(self) -> Tool {
        match self {
            Self::Claude => Tool::Claude,
            Self::OpenCode => Tool::OpenCode,
            Self::Codex => Tool::Codex,
            Self::Omp => Tool::Omp,
            Self::Hermes => Tool::Hermes,
        }
    }

    pub(crate) fn validate_launch(
        self,
        args: &[String],
        system_prompt: Option<&str>,
    ) -> Result<()> {
        let tool = self.tool().into();
        match self {
            Self::Claude => ensure!(
                !crate::commands::launch::is_background_from_args(&tool, args),
                "sandbox launch requires the Claude PTY; --print is unsupported"
            ),
            Self::OpenCode => {
                ensure!(
                    system_prompt.is_none(),
                    "OpenCode sandbox launch does not support --hcom-system-prompt"
                );
                crate::tools::opencode_preprocessing::reject_foreign_server(args)?;
            }
            Self::Codex => validate_codex_interactive_args(args)?,
            // The OMP launch path has no system-prompt channel; refuse rather than drop it.
            Self::Omp => ensure!(
                system_prompt.is_none(),
                "OMP sandbox launch does not support --hcom-system-prompt"
            ),
            Self::Hermes => {
                ensure!(
                    system_prompt.is_none(),
                    "Hermes sandbox launch does not support --hcom-system-prompt"
                );
                crate::tools::hermes_preprocessing::validate_managed_gateway(args)?;
            }
        }
        let errors = crate::launcher::validate_tool_args(&tool, args);
        ensure!(errors.is_empty(), "{}", errors.join("\n"));
        Ok(())
    }

    pub(crate) fn validate_startup(self, initial_prompt: Option<&str>) -> Result<()> {
        // OpenCode 2 creates the session and plugin endpoint on its first prompt.
        ensure!(
            self != Self::OpenCode || initial_prompt.is_some_and(|text| !text.trim().is_empty()),
            "OpenCode sandbox launch requires --hcom-prompt to create its session"
        );
        ensure!(
            self != Self::Hermes || initial_prompt.is_some_and(|text| !text.trim().is_empty()),
            "Hermes sandbox launch requires --hcom-prompt to open its gateway session"
        );
        Ok(())
    }

    #[cfg(target_os = "linux")]
    pub(super) fn configure_launch(
        self,
        mut params: LaunchParams,
        system_prompt: Option<String>,
    ) -> LaunchParams {
        let tool = match self {
            Self::Claude => {
                if let Some(prompt) = system_prompt {
                    crate::hooks::runtime::insert_before_separator(
                        &mut params.args,
                        ["--append-system-prompt".into(), prompt],
                    );
                }
                // Pin delivery for reference images predating Claude's native mod.
                params.env.get_or_insert_with(Default::default).insert(
                    crate::hooks::claude_mod::DELIVERY_ENV.into(),
                    "inject".into(),
                );
                LaunchTool::CLAUDE_PTY
            }
            Self::OpenCode => Tool::OpenCode.into(),
            Self::Codex => {
                params.system_prompt = system_prompt;
                Tool::Codex.into()
            }
            Self::Omp => Tool::Omp.into(),
            Self::Hermes => {
                crate::hooks::runtime::insert_before_separator(&mut params.args, ["--cli".into()]);
                let env = params.env.get_or_insert_with(Default::default);
                env.insert("HCOM_MANAGED_HERMES_GATEWAY".into(), "1".into());
                env.insert("HERMES_TUI_GATEWAY_URL".into(), String::new());
                env.insert("HERMES_DISABLE_LAZY_INSTALLS".into(), "1".into());
                Tool::Hermes.into()
            }
        };
        params.tool = tool.as_str().into();
        params
    }

    #[cfg(target_os = "linux")]
    pub(super) fn delivery_endpoint(self) -> &'static str {
        match self {
            Self::Claude | Self::Codex => "inject",
            Self::OpenCode | Self::Omp | Self::Hermes => "plugin",
        }
    }
}

fn validate_codex_interactive_args(args: &[String]) -> Result<()> {
    let flags = Tool::Codex.spec().args;
    let mut args = args.iter().peekable();
    while let Some(token) = args.next() {
        ensure!(
            token.starts_with('-') && token != "-" && token != "--",
            "sandbox Codex requires a new interactive session; pass startup text with --hcom-prompt"
        );
        let Some((option, inline)) = flags.option(token) else {
            ensure!(
                token.starts_with("--"),
                "sandbox Codex requires a new interactive session; unsupported short option {token}"
            );
            continue;
        };
        ensure!(
            !matches!(
                option.as_str(),
                "--help" | "--version" | "--remote" | "--remote-auth-token-env" | "--cloud"
            ),
            "sandbox Codex requires a new interactive session; {option} is unsupported"
        );
        if !inline && flags.value.contains(&option.as_str()) {
            // Codex accepts multiple paths only when --image takes a separate value.
            while args.peek().is_some_and(|value| !value.starts_with('-')) {
                args.next();
                if option != "--image" {
                    break;
                }
            }
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn transcript_path(
    tool: &str,
    transcript: Option<String>,
    session: Option<String>,
) -> Result<std::path::PathBuf> {
    use anyhow::Context;
    use std::path::Path;

    ensure!(
        tool == Tool::Claude.as_str(),
        "transcript view is unavailable for this guest tool"
    );
    let path = transcript
        .filter(|path| !path.is_empty())
        .context("guest worker transcript is unavailable")?;
    let session = session.context("guest worker has no session")?;
    let path = Path::new(&path).canonicalize()?;
    ensure!(
        (path.starts_with("/sandbox") || path.starts_with("/home/sandbox/.claude"))
            && path.components().any(|part| part.as_os_str() == "projects")
            && path.file_name().and_then(|name| name.to_str()) == Some(&format!("{session}.jsonl")),
        "guest transcript is outside its session path"
    );
    Ok(path)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn managed_launch_rejects_tool_arguments_that_prevent_session_binding() {
        let print = ["--print".into()];
        let server = ["--server=http://localhost:3333".into()];
        let rpc_mode = ["--mode=rpc".into()];
        let omp_print = ["-p".into(), "hello".into()];
        let omp_acp = ["acp".into()];
        let hermes_resume = ["chat".into(), "--resume".into(), "old".into()];
        let hermes_continue = ["-c".into()];
        let hermes_oneshot = ["-z".into(), "hi".into()];
        let hermes_safe_mode = ["--safe-mode".into()];
        let hermes_tui = ["--tui".into()];
        let cases = [
            (
                GuestTool::Claude,
                print.as_slice(),
                None,
                "--print is unsupported",
            ),
            (
                GuestTool::OpenCode,
                server.as_slice(),
                Some("system prompt"),
                "does not support --hcom-system-prompt",
            ),
            (
                GuestTool::OpenCode,
                server.as_slice(),
                None,
                "--server is not supported",
            ),
            (
                GuestTool::Omp,
                rpc_mode.as_slice(),
                None,
                "can disable the interactive extension host",
            ),
            (
                GuestTool::Omp,
                omp_print.as_slice(),
                None,
                "runs non-interactively and exits",
            ),
            (
                GuestTool::Omp,
                omp_acp.as_slice(),
                None,
                "starts an ACP stdio server",
            ),
            (
                GuestTool::Omp,
                &[],
                Some("system prompt"),
                "does not support --hcom-system-prompt",
            ),
            (
                GuestTool::Hermes,
                &[],
                Some("system prompt"),
                "does not support --hcom-system-prompt",
            ),
            (
                GuestTool::Hermes,
                hermes_resume.as_slice(),
                None,
                "requires a new interactive session",
            ),
            (
                GuestTool::Hermes,
                hermes_continue.as_slice(),
                None,
                "requires a new interactive session",
            ),
            (
                GuestTool::Hermes,
                hermes_oneshot.as_slice(),
                None,
                "answers one prompt and exits",
            ),
            (
                GuestTool::Hermes,
                hermes_safe_mode.as_slice(),
                None,
                "requires the classic CLI and its gateway plugin",
            ),
            (
                GuestTool::Hermes,
                hermes_tui.as_slice(),
                None,
                "requires the classic CLI and its gateway plugin",
            ),
        ];
        for (tool, args, system_prompt, expected) in cases {
            let error = tool.validate_launch(args, system_prompt).unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
        }
    }

    #[test]
    fn managed_codex_keeps_native_settings_and_rejects_other_entry_points() {
        let check = |args: &[&str]| {
            GuestTool::Codex.validate_launch(
                &args.iter().map(|arg| (*arg).into()).collect::<Vec<_>>(),
                None,
            )
        };
        assert!(check(&["-c", "model=test", "-mtest", "--profile=review"]).is_ok());
        assert!(check(&["--image", "first.png", "second.png", "-mtest"]).is_ok());
        for args in [
            &["-c", "model=test", "exec"][..],
            &["--some-flag", "login"],
            &["-h"],
            &["-V"],
            &["-hV"],
            &["-Vh"],
            &["--image=first.png", "exec"],
            &["--remote=ws://localhost:3000"],
            &["--cloud"],
            &["--", "resume"],
        ] {
            let error = check(args).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("requires a new interactive session")
            );
        }
    }

    #[test]
    fn managed_launch_keeps_each_tools_startup_and_delivery_contract() {
        let claude = GuestTool::Claude.configure_launch(
            LaunchParams {
                args: vec!["--".into(), "fixture".into()],
                ..Default::default()
            },
            Some("system prompt".into()),
        );
        assert_eq!(claude.tool, "claude-pty");
        assert_eq!(
            claude.args,
            ["--append-system-prompt", "system prompt", "--", "fixture"]
        );
        assert_eq!(
            claude.env.unwrap()[crate::hooks::claude_mod::DELIVERY_ENV],
            GuestTool::Claude.delivery_endpoint()
        );
        assert!(GuestTool::Claude.validate_startup(None).is_ok());

        let opencode = GuestTool::OpenCode.configure_launch(
            LaunchParams {
                args: vec!["--model".into(), "operator/model".into()],
                ..Default::default()
            },
            None,
        );
        assert_eq!(opencode.tool, "opencode");
        assert_eq!(opencode.args, ["--model", "operator/model"]);
        assert!(opencode.env.is_none());
        assert_eq!(GuestTool::OpenCode.delivery_endpoint(), "plugin");
        assert!(GuestTool::OpenCode.validate_startup(Some(" ")).is_err());

        let codex = GuestTool::Codex
            .configure_launch(LaunchParams::default(), Some("system prompt".into()));
        assert_eq!(codex.tool, "codex");
        assert!(codex.env.is_none());
        assert_eq!(codex.system_prompt.as_deref(), Some("system prompt"));
        assert_eq!(GuestTool::Codex.delivery_endpoint(), "inject");

        let omp = GuestTool::Omp.configure_launch(LaunchParams::default(), None);
        assert_eq!(omp.tool, "omp");
        assert!(omp.system_prompt.is_none());
        assert_eq!(GuestTool::Omp.delivery_endpoint(), "plugin");

        let hermes = GuestTool::Hermes.configure_launch(
            LaunchParams {
                args: vec!["--yolo".into()],
                ..Default::default()
            },
            None,
        );
        assert_eq!(hermes.tool, "hermes");
        assert_eq!(hermes.args, ["--yolo", "--cli"]);
        assert!(hermes.system_prompt.is_none());
        let env = hermes.env.unwrap();
        assert_eq!(env["HCOM_MANAGED_HERMES_GATEWAY"], "1");
        assert_eq!(env["HERMES_TUI_GATEWAY_URL"], "");
        assert_eq!(GuestTool::Hermes.delivery_endpoint(), "plugin");
        assert!(GuestTool::Hermes.validate_startup(None).is_err());
        assert!(
            GuestTool::Hermes
                .validate_launch(&["-p".into(), "worker".into(), "--yolo".into()], None)
                .is_ok()
        );
    }
}
