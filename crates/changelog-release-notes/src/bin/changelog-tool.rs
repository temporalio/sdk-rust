//! Shared changelog operations for SDK release scripts.

use anyhow::{Context, Result, bail};
use changelog_release_notes::{
    ReleaseOptions, check_changelog, check_fragments, core_notes, prepare_release,
    published_changelog_release_notes, published_release_notes, update_core,
    workspace_changelog::{changed_paths, check_independent, select_checks},
};
use chrono::NaiveDate;
use clap::{Parser, Subcommand};
use std::{fs, path::PathBuf};

#[derive(Parser)]
#[command(about = "Manage SDK changelog fragments and release notes")]
struct Cli {
    #[arg(long, global = true, default_value = ".", help = "SDK repository root")]
    repo: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    #[command(about = "Select the Rust workspace's SDK and Core changelog checks")]
    SelectChecks {
        #[arg(long)]
        base: String,
        #[arg(long, default_value = "HEAD")]
        head: String,
    },
    #[command(
        about = "Validate independently versioned crate changelogs and require new fragments for changed crates"
    )]
    CheckIndependent {
        #[arg(long)]
        base: Option<String>,
        #[arg(long, default_value = "HEAD")]
        head: String,
    },
    #[command(about = "Update Core and import its changelog entries as SDK fragments")]
    UpdateCore {
        #[arg(long)]
        submodule: PathBuf,
        #[arg(long)]
        revision: Option<String>,
        #[arg(long)]
        from: Option<String>,
        #[arg(long, default_value = "changelog")]
        fragments: PathBuf,
    },
    #[command(about = "Generate publishing notes from the changelog and optional Core commits")]
    ReleaseNotes {
        #[arg(long)]
        submodule: Option<PathBuf>,
        #[arg(long)]
        version: String,
        #[arg(long, value_name = "YYYY-MM-DD")]
        date: Option<NaiveDate>,
        #[arg(long, default_value = "CHANGELOG.md")]
        changelog: PathBuf,
        #[arg(long, requires = "submodule")]
        from: Option<String>,
        #[arg(long, default_value = "HEAD", requires = "submodule")]
        to: String,
        #[arg(long)]
        output: Option<PathBuf>,
    },
    #[command(about = "Validate the changelog and its fragments")]
    Check {
        #[arg(long, default_value = "changelog")]
        fragments: PathBuf,
        #[arg(long)]
        changelog: Option<PathBuf>,
        #[arg(long)]
        base: Option<String>,
        #[arg(long, default_value = "HEAD")]
        head: String,
        #[arg(long)]
        require_new: bool,
        #[arg(
            long,
            conflicts_with = "require_new",
            help = "Reject pending fragments before publishing a release"
        )]
        require_no_fragments: bool,
    },
    #[command(about = "Write a dated release section and consume its fragments")]
    Prepare {
        #[arg(long, default_value = "changelog")]
        fragments: PathBuf,
        #[arg(long, default_value = "CHANGELOG.md")]
        changelog: PathBuf,
        #[arg(long)]
        version: String,
        #[arg(long, value_name = "YYYY-MM-DD")]
        date: NaiveDate,
    },
    #[command(about = "Extract Core notes using the SDK repository's Git links")]
    CoreNotes {
        #[arg(long)]
        submodule: PathBuf,
        #[arg(long)]
        version: String,
        #[arg(long)]
        from: Option<String>,
        #[arg(long, default_value = "HEAD")]
        to: String,
    },
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let repo = cli
        .repo
        .canonicalize()
        .with_context(|| format!("invalid repository: {}", cli.repo.display()))?;
    match cli.command {
        Command::SelectChecks { base, head } => {
            let checks = select_checks(&changed_paths(&repo, &base, &head)?);
            println!("sdk={}\ncore={}", checks.sdk, checks.core);
        }
        Command::CheckIndependent { base, head } => {
            check_independent(&repo, base.as_deref(), &head)?;
        }
        Command::UpdateCore {
            submodule,
            revision,
            from,
            fragments,
        } => {
            let count = update_core(
                &repo,
                &submodule,
                &fragments,
                revision.as_deref(),
                from.as_deref(),
            )?;
            println!("Updated Core; created {count} changelog fragments");
        }
        Command::ReleaseNotes {
            submodule,
            version,
            date,
            changelog,
            from,
            to,
            output,
        } => {
            let notes = match submodule {
                Some(submodule) => published_release_notes(
                    &repo,
                    &changelog,
                    &submodule,
                    &version,
                    date,
                    from.as_deref(),
                    &to,
                )?,
                None => published_changelog_release_notes(&repo, &changelog, &version, date)?,
            };
            match output {
                Some(path) => fs::write(repo.join(path), notes)?,
                None => print!("{notes}"),
            }
        }
        Command::Check {
            fragments,
            changelog,
            base,
            head,
            require_new,
            require_no_fragments,
        } => {
            if let Some(changelog) = changelog {
                let text = fs::read_to_string(repo.join(changelog))?;
                check_changelog(&text)?;
            }
            let pending = check_fragments(&repo, &fragments, base.as_deref(), &head, require_new)?;
            if require_no_fragments && !pending.is_empty() {
                let paths: Vec<_> = pending.into_iter().map(|fragment| fragment.path).collect();
                bail!(
                    "I found fragments that weren't merged into the changelog:\n{}",
                    paths.join("\n")
                );
            }
        }
        Command::Prepare {
            fragments,
            changelog,
            version,
            date,
        } => {
            let count = prepare_release(
                &repo,
                &changelog,
                &fragments,
                &ReleaseOptions {
                    version: &version,
                    date,
                },
            )?;
            println!("Prepared release {version}; consumed {count} changelog fragments");
        }
        Command::CoreNotes {
            submodule,
            version,
            from,
            to,
        } => {
            let notes = core_notes(&repo, &submodule, &version, from.as_deref(), &to)?;
            if !notes.is_empty() {
                println!("{notes}");
            }
        }
    }
    Ok(())
}
