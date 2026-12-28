use crate::corpus::digest;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::Command,
};

pub(crate) struct Fingerprints {
    pub values: BTreeMap<PathBuf, Result<String, String>>,
    pub receipt: Value,
}

fn decode(paths: &[PathBuf], bytes: &[u8]) -> BTreeMap<PathBuf, Result<String, String>> {
    let mut values = BTreeMap::new();
    let mut protocol_error = None;
    for line in bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
    {
        let parsed: Result<Value, _> = serde_json::from_slice(line);
        let Ok(value) = parsed else {
            protocol_error = Some("Comparator emitted invalid JSONL");
            continue;
        };
        let Some(path) = value["path"].as_str().map(PathBuf::from) else {
            protocol_error = Some("Comparator emitted a record without a path");
            continue;
        };
        if !paths.contains(&path) || values.contains_key(&path) {
            protocol_error = Some("Comparator emitted an unexpected or duplicate path");
            continue;
        }
        let fingerprint = if let Some(error) = value.get("error").filter(|error| !error.is_null()) {
            Err(error
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| error.to_string()))
        } else if let Some(fingerprint) = value["fingerprint"].as_str().filter(|s| !s.is_empty()) {
            Ok(fingerprint.to_owned())
        } else {
            Err("Comparator emitted neither a fingerprint nor an error".to_owned())
        };
        values.insert(path, fingerprint);
    }
    for path in paths {
        if let Some(error) = protocol_error {
            values.insert(path.clone(), Err(error.to_owned()));
        } else {
            values
                .entry(path.clone())
                .or_insert_with(|| Err("Comparator did not report this history".to_owned()));
        }
    }
    values
}

pub(crate) fn collect(binary: &Path, paths: &[PathBuf]) -> Fingerprints {
    let initial = fs::read(binary).map(|bytes| digest(&bytes));
    let mut values = BTreeMap::new();
    let mut sessions = Vec::new();
    for batch in paths.chunks(128) {
        match Command::new(binary).arg("fingerprint").args(batch).output() {
            Ok(output) => {
                // A nonzero exit may still contain valid per-path fingerprints and errors.
                values.extend(decode(batch, &output.stdout));
                sessions.push(json!({
                    "exit_code": output.status.code(),
                    "stderr": String::from_utf8_lossy(&output.stderr),
                }));
            }
            Err(error) => {
                for path in batch {
                    values.insert(
                        path.clone(),
                        Err(format!("Cannot execute comparator: {error}")),
                    );
                }
            }
        }
    }
    let final_hash = fs::read(binary).map(|bytes| digest(&bytes));
    let stable = matches!((&initial, &final_hash), (Ok(before), Ok(after)) if before == after);
    if !stable {
        for path in paths {
            values.insert(
                path.clone(),
                Err("Comparator unavailable or changed during planning".to_owned()),
            );
        }
    }
    Fingerprints {
        values,
        receipt: json!({
            "binary": binary, "binary_sha256": initial.ok(),
            "stable_binary": stable, "sessions": sessions,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn per_path_errors_and_missing_results_are_not_fingerprints() {
        let paths = ["a.json", "b.json", "c.json"].map(PathBuf::from);
        let values = decode(
            &paths,
            br#"{"path":"a.json","fingerprint":"core-v1:abc"}
{"path":"b.json","error":"unknown marker"}
"#,
        );
        assert_eq!(values[&paths[0]], Ok("core-v1:abc".to_owned()));
        assert_eq!(values[&paths[1]], Err("unknown marker".to_owned()));
        assert!(values[&paths[2]].is_err());
    }

    #[test]
    fn ambiguous_or_invalid_protocol_keeps_every_input() {
        let paths = [PathBuf::from("a.json")];
        for bytes in [
            b"not JSON\n".as_slice(),
            br#"{"path":"a.json","fingerprint":"first"}
{"path":"a.json","fingerprint":"second"}"#
                .as_slice(),
        ] {
            assert!(decode(&paths, bytes)[&paths[0]].is_err());
        }
    }
}
