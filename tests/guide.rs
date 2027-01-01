//! Keeps the configuration examples in the guide valid.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use ballast::config::Config;

/// The TOML blocks of a Markdown file.
fn examples(markdown: &str) -> impl Iterator<Item = &str> {
    markdown
        .split("```toml\n")
        .skip(1)
        .filter_map(|rest| rest.split("```").next())
}

/// Adds the parts that every configuration needs and `example` leaves out.
fn complete(example: &str) -> String {
    let mut text = String::new();
    if !example.contains('[') {
        text += "[[pools]]\nname = \"api\"\nupstreams = [\"a:1\"]\n"; // A setting on its own.
    }
    text += example;
    if !text.contains("[server]") {
        text += "\n[server]\nlisten = \"127.0.0.1:0\"\n";
    }
    if !text.contains("[[pools]]") {
        text += "\n[[pools]]\nname = \"api\"\nupstreams = [\"a:1\"]\n";
    }
    if !text.contains("[[routes]]") {
        text += "\n[[routes]]\npath_prefix = \"/\"\npool = \"api\"\n";
    }
    text
}

#[test]
fn examples_in_the_guide_are_valid() {
    let guide = Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/guide");
    let mut checked = 0;
    for entry in fs::read_dir(guide).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|e| e != "md") {
            continue;
        }
        for example in examples(&fs::read_to_string(&path).unwrap()) {
            if let Err(error) = Config::parse(&complete(example)) {
                panic!("{}: {error}\n{example}", path.display());
            }
            checked += 1;
        }
    }
    assert!(checked >= 10, "found only {checked} examples");
}

#[test]
fn the_guide_describes_every_setting() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    // The sample configuration uses every setting there is.
    let sample = fs::read_to_string(root.join("ballast.toml")).unwrap();
    let settings: BTreeSet<_> = sample
        .lines()
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| Some(line.split_once(" = ")?.0))
        .collect();
    assert!(settings.len() > 30);
    let reference = fs::read_to_string(root.join("docs/guide/configuration.md")).unwrap();
    for setting in settings {
        assert!(
            reference.contains(&format!("| `{setting}` |")),
            "{setting} is missing from docs/guide/configuration.md"
        );
    }
}
