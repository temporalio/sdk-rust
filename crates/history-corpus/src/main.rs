mod corpus;
mod enrollment;
mod fingerprints;
mod fresh;
mod inventory;
mod ledger;
mod process;
mod replay_environment;
mod sources;

use anyhow::{Result, bail};
use clap::{Parser, Subcommand};
use std::{env, path::PathBuf};

#[derive(Parser)]
#[command(about = "Capture released Rust SDK histories and replay their original sources")]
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
    /// Reconcile every pinned release definition with source, instances, reviews and exact receipts.
    ReleaseLedger {
        #[arg(long)]
        inventory: PathBuf,
        #[arg(long)]
        output: PathBuf,
        #[arg(long)]
        harness_list: Option<PathBuf>,
        /// JSON array of corpus/producing/current report paths; never an enrollment list.
        #[arg(long)]
        validation_sets: PathBuf,
    },
    /// Record a source-anchored disposition for exact original release definition keys.
    ReviewRelease {
        #[arg(long)]
        ledger: PathBuf,
        #[arg(long = "test", required = true)]
        tests: Vec<String>,
        #[arg(long)]
        status: String,
        #[arg(long)]
        reason: String,
        /// Source path:start-line:end-line at the ledger's immutable release revision.
        #[arg(long = "evidence", required = true)]
        evidence: Vec<String>,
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
    /// Read the corpus pin from a committed SDK revision, not working-tree files.
    ApprovedRef {
        #[arg(long)]
        trusted_revision: String,
    },
    /// Fetch immutable SDK source commits named by an already trusted corpus.
    FetchSources { corpus: PathBuf },
    /// Inventory test definitions, source root evidence, parameter instances, and capture gaps.
    Inventory {
        #[arg(long)]
        output: PathBuf,
        #[arg(long)]
        harness_list: Option<PathBuf>,
        #[arg(long = "receipts")]
        receipts: Vec<PathBuf>,
        /// Inspect the exact committed release tree rather than the current checkout.
        #[arg(long)]
        revision: Option<String>,
    },
    /// Run the original opted-in tests against a real local CLI server.
    Capture {
        #[arg(
            long,
            conflicts_with = "revision",
            required_unless_present = "revision"
        )]
        release: Option<String>,
        /// Capture committed development sources without claiming a released producer.
        #[arg(long, conflicts_with = "release", required_unless_present = "release")]
        revision: Option<String>,
        #[arg(long)]
        output: Option<PathBuf>,
        /// Resolve a missing lockfile from unchanged source manifests with the pinned compiler.
        #[arg(long)]
        resolve_dependencies: bool,
        /// Prefer compiler-compatible packages while resolving unchanged original constraints.
        #[arg(long, requires = "resolve_dependencies")]
        msrv_fallback: bool,
        /// Run only these exact recipe IDs; repeat for a bounded capture batch.
        #[arg(long = "recipe")]
        recipes: Vec<String>,
    },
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
    // Release reviews must remain usable while unrelated enrollment edits are in progress.
    let command = match cli.command {
        Action::ReleaseLedger {
            inventory,
            output,
            harness_list,
            validation_sets,
        } => {
            return ledger::reconcile(
                &env::current_dir()?,
                &inventory,
                &output,
                harness_list.as_deref(),
                &validation_sets,
            );
        }
        Action::ReviewRelease {
            ledger,
            tests,
            status,
            reason,
            evidence,
        } => {
            return ledger::review(
                &env::current_dir()?,
                &ledger,
                &tests,
                &status,
                &reason,
                &evidence,
            );
        }
        command => command,
    };
    let load_enrollments = matches!(
        &command,
        Action::Capture { .. }
            | Action::Fresh { .. }
            | Action::Enrollments { .. }
            | Action::Inventory { .. }
    );
    let mut app = corpus::Corpus::from_current_directory(load_enrollments)?;
    app.native_build_dir = cli.native_build_dir;
    let passed = match command {
        Action::Fresh { output } => {
            app.fresh(&output).await?;
            true
        }
        Action::ReleaseLedger { .. } | Action::ReviewRelease { .. } => unreachable!(),
        Action::Verify { corpus, report } => {
            app.verify_sources(&corpus, &report)?;
            true
        }
        Action::Enrollments { output } => {
            app.write_enrollments(&output)?;
            true
        }
        Action::ApprovedRef { trusted_revision } => {
            println!("{}", app.approved_ref(&trusted_revision)?);
            true
        }
        Action::FetchSources { corpus } => {
            app.fetch_sources(&corpus)?;
            true
        }
        Action::Inventory {
            output,
            harness_list,
            receipts,
            revision,
        } => {
            let snapshot = revision
                .as_deref()
                .map(|revision| app.inventory_snapshot(revision))
                .transpose()?;
            inventory::run(
                snapshot
                    .as_ref()
                    .map_or(app.root.as_path(), |(path, _)| path.as_path()),
                &output,
                harness_list.as_deref(),
                &receipts,
                snapshot.as_ref().map(|(_, revision)| revision.as_str()),
                &app.recipes,
            )?;
            true
        }
        Action::Capture {
            release,
            revision,
            output,
            resolve_dependencies,
            msrv_fallback,
            recipes,
        } => {
            let output = output
                .or_else(|| env::var_os("TEMPORAL_TEST_HISTORY_DIR").map(PathBuf::from))
                .ok_or_else(|| {
                    anyhow::anyhow!("Capture requires --output or TEMPORAL_TEST_HISTORY_DIR")
                })?;
            let released = release.is_some();
            let reference = release
                .or(revision)
                .expect("Clap requires a source reference");
            app.capture(
                &reference,
                released,
                &output,
                resolve_dependencies,
                msrv_fallback,
                &recipes,
            )
            .await?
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
