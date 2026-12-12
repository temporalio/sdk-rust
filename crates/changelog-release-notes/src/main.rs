//! Print SDK Core changelog and commit notes for a Git revision range.

use anyhow::{Context, Result, bail};
use changelog_release_notes::range::{changelog_path, release_notes};
use std::env;

fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    let from = args
        .next()
        .filter(|arg| arg == "--from")
        .and_then(|_| args.next())
        .context("expected --from <sha>")?;
    let to = args
        .next()
        .filter(|arg| arg == "--to")
        .and_then(|_| args.next())
        .context("expected --to <sha>")?;
    let changelog = match args.next().as_deref() {
        None => "core".to_owned(),
        Some("--changelog") => args.next().context("expected --changelog <rust|core>")?,
        Some(_) => bail!("expected --changelog <rust|core>"),
    };
    println!(
        "{}",
        release_notes(
            &env::current_dir()?,
            &from,
            &to,
            changelog_path(&changelog)?
        )?
        .join("\n")
    );
    Ok(())
}
