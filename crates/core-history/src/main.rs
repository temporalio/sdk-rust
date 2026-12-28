mod structure;

use serde_json::{Value, json, value::RawValue};
use std::{
    collections::BTreeMap,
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
    fingerprint_json(&fs::read(path)?)
}

fn fingerprint_json(bytes: &[u8]) -> Result<String, Box<dyn Error>> {
    let history = serde_json::from_slice(bytes)?;
    // `arbitrary_precision` changes how Serde presents numbers to other SDK
    // crates in a workspace build. Keep lossy numbers out of deduplication
    // without enabling that feature.
    check_numbers(serde_json::from_slice(bytes)?, &history)?;
    structure::fingerprint(history)
}

fn check_numbers(raw: &RawValue, parsed: &Value) -> Result<(), Box<dyn Error>> {
    match parsed {
        Value::Object(fields) => {
            for (key, raw_field) in serde_json::from_str::<BTreeMap<String, &RawValue>>(raw.get())?
            {
                check_numbers(raw_field, &fields[&key])?;
            }
        }
        Value::Array(items) => {
            for (raw_item, parsed_item) in serde_json::from_str::<Vec<&RawValue>>(raw.get())?
                .into_iter()
                .zip(items)
            {
                check_numbers(raw_item, parsed_item)?;
            }
        }
        Value::Number(number) if number.to_string() != raw.get() => {
            return Err("numeric literal would change when parsed as JSON".into());
        }
        _ => {}
    }
    Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_numbers_that_would_collapse_into_another_history() {
        let history =
            |number| format!(r#"{{"events":[{{"futureField":{{"values":[{number}]}}}}]}}"#);
        for number in ["1.25", "18446744073709551615"] {
            assert!(fingerprint_json(history(number).as_bytes()).is_ok());
        }
        for number in ["1.25000000000000001", "18446744073709551617"] {
            let err = fingerprint_json(history(number).as_bytes()).unwrap_err();
            assert!(err.to_string().contains("numeric literal"), "{err}");
        }
    }
}
