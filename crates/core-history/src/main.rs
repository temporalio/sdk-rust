mod structure;

use serde_json::json;
use std::{
    env,
    error::Error,
    fs,
    io::{self, BufWriter, Write},
    path::Path,
    process::ExitCode,
};

const USAGE: &str = "Usage: core-history fingerprint HISTORY.json [HISTORY.json ...]\n\
                     Emits one JSON line per input with its path and fingerprint or error.";

fn fingerprint(path: &Path) -> Result<String, Box<dyn Error>> {
    let history = serde_json::from_slice(&fs::read(path)?)?;
    structure::fingerprint(history)
}

fn main() -> io::Result<ExitCode> {
    let mut args = env::args_os().skip(1);
    let command = args.next();
    if matches!(
        command.as_deref().and_then(|s| s.to_str()),
        Some("-h" | "--help")
    ) {
        println!("{USAGE}");
        return Ok(ExitCode::SUCCESS);
    }
    let mut paths = args.peekable();
    if command.as_deref().and_then(|s| s.to_str()) != Some("fingerprint") || paths.peek().is_none()
    {
        eprintln!("{USAGE}");
        return Ok(ExitCode::from(2));
    }
    let mut out = BufWriter::new(io::stdout().lock());
    let mut success = true;
    for path in paths {
        let path = Path::new(&path);
        let row = match fingerprint(path) {
            Ok(key) => json!({ "path": path.to_string_lossy(), "fingerprint": key }),
            Err(error) => {
                success = false;
                json!({ "path": path.to_string_lossy(), "error": error.to_string() })
            }
        };
        writeln!(out, "{row}")?;
    }
    out.flush()?;
    Ok(if success {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}
