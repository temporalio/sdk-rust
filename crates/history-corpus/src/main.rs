mod corpus;
mod enrollment;
mod fingerprints;
mod fresh;
mod process;
mod replay_environment;
mod sources;

use anyhow::{Result, bail};
use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
#[command(about = "Export Rust SDK test histories and replay their original sources")]
struct Cli {
    /// Explicit per-runtime native target/build cache; never share between Git revisions.
    #[arg(long, global = true)]
    native_build_dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Export the checkout's release-intended selection and strictly replay every fresh case.
    Fresh {
        #[arg(long)]
        output: PathBuf,
    },
    /// Verify immutable cases and reconstruct their original sources without an SDK build.
    Verify {
        corpus: PathBuf,
        #[arg(long)]
        report: PathBuf,
    },
    /// Inspect the discovered test-local declarations and their identity/root counts.
    Enrollments {
        #[arg(long)]
        output: PathBuf,
    },
    /// Fetch immutable SDK source commits named by an already trusted corpus.
    FetchSources { corpus: PathBuf },
    /// Compile the committed original workflows against the selected SDK/Core.
    Replay {
        corpus: PathBuf,
        #[arg(long, default_value = "HEAD")]
        runtime: String,
        #[arg(long)]
        report: PathBuf,
        /// Retained runtime lockfile, required when that runtime did not commit one.
        #[arg(long)]
        dependency_lockfile: Option<PathBuf>,
    },
    /// Write a conservative publication plan without modifying fresh cases.
    Dedup {
        corpus: PathBuf,
        #[arg(long)]
        against: Option<PathBuf>,
        #[arg(long)]
        validation: PathBuf,
        /// Explicit prebuilt shared Core comparator; used only for publication planning.
        #[arg(long)]
        core_history: Option<PathBuf>,
        #[arg(long)]
        output: PathBuf,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let load_enrollments = matches!(
        &cli.command,
        Action::Fresh { .. } | Action::Enrollments { .. }
    );
    let mut app = corpus::Corpus::from_current_directory(load_enrollments)?;
    app.native_build_dir = cli.native_build_dir;
    let passed = match cli.command {
        Action::Fresh { output } => {
            app.fresh(&output).await?;
            true
        }
        Action::Verify { corpus, report } => {
            app.verify_sources(&corpus, &report)?;
            true
        }
        Action::Enrollments { output } => {
            app.write_enrollments(&output)?;
            true
        }
        Action::FetchSources { corpus } => {
            app.fetch_sources(&corpus)?;
            true
        }
        Action::Replay {
            corpus,
            runtime,
            report,
            dependency_lockfile,
        } => {
            app.replay(&corpus, &runtime, &report, dependency_lockfile.as_deref())
                .await?
        }
        Action::Dedup {
            corpus,
            against,
            validation,
            core_history,
            output,
        } => {
            app.dedup(
                &corpus,
                against.as_deref(),
                &validation,
                &output,
                core_history.as_deref(),
            )?;
            true
        }
    };
    if !passed {
        bail!("History validation failed; inspect the report and retained logs");
    }
    Ok(())
}
