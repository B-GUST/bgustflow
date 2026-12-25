//! License and path hygiene checks for the bgustflow crate.
//!
//! These tests are intentionally standalone: they use only `std`, so they
//! compile without dev-dependencies and without linking the `bgustflow` binary
//! target. They assert the dual-licensing artifacts that every distribution of
//! this crate must carry:
//!
//!   AGPL-3.0-only OR LicenseRef-Commercial
//!
//! plus the absence of developer-specific filesystem paths under `src/` and of
//! leftover temporary/backup/patch files in the workspace.

use std::fs;
use std::path::{Path, PathBuf};

/// SPDX expression that must be declared by `Cargo.toml` and `NOTICE`.
const SPDX_EXPRESSION: &str = "AGPL-3.0-only OR LicenseRef-Commercial";

/// Personal filesystem path fragments that must never appear under `src/`.
const PERSONAL_PATH_FRAGMENTS: &[&str] = &[concat!("/", "home/"), concat!("/", "Users/")];

/// Directory names skipped when scanning the workspace for stray files.
const SCAN_SKIP_DIRS: &[&str] = &[
    "target",
    "node_modules",
    ".git",
    "models",
    "gcc",
    ".GCC",
    ".aiyoucli",
    ".antigravitycli",
    ".gemini",
    ".claude",
    ".agents",
];

/// Root of the crate being tested (set by Cargo at compile time).
fn crate_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// Reads a file that must exist, panicking with the exact path when it does not.
fn read_required(relative: &str) -> String {
    let path = crate_root().join(relative);
    fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("expected '{}' to be readable: {}", path.display(), e))
}

/// Collects every regular file under `dir`, skipping build and cache trees.
fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let entries = fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("cannot read directory '{}': {}", dir.display(), e));

    for entry in entries {
        let entry =
            entry.unwrap_or_else(|e| panic!("cannot read an entry of '{}': {}", dir.display(), e));
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().to_string();

        if path.is_dir() {
            if SCAN_SKIP_DIRS.contains(&name.as_str()) {
                continue;
            }
            collect_files(&path, out);
        } else {
            out.push(path);
        }
    }
}

#[test]
fn license_file_is_the_full_gnu_agpl_v3() {
    let text = read_required("LICENSE");

    assert!(
        text.contains("GNU AFFERO GENERAL PUBLIC LICENSE"),
        "LICENSE must be the GNU Affero General Public License text"
    );
    assert!(
        text.contains("Version 3, 19 November 2007"),
        "LICENSE must be GNU AGPL version 3"
    );
    assert!(
        text.contains("TERMS AND CONDITIONS"),
        "LICENSE must carry the AGPL terms and conditions"
    );
    assert!(
        text.contains("END OF TERMS AND CONDITIONS"),
        "LICENSE looks truncated: the closing marker of the AGPL is missing"
    );
    assert!(
        text.contains("13. Remote Network Interaction"),
        "LICENSE must contain section 13, the network-use clause of the AGPL"
    );
    assert!(
        text.len() > 20_000,
        "LICENSE is only {} bytes; the verbatim AGPL-3.0 text is much longer",
        text.len()
    );
}

#[test]
fn commercial_license_file_is_present_and_identifies_itself() {
    let text = read_required("COMMERCIAL_LICENSE.md");

    assert!(
        !text.trim().is_empty(),
        "COMMERCIAL_LICENSE.md must not be empty"
    );
    assert!(
        text.contains("B-GUST"),
        "COMMERCIAL_LICENSE.md must name B-GUST as the licensor"
    );
    assert!(
        text.contains("LicenseRef-Commercial"),
        "COMMERCIAL_LICENSE.md must identify itself as LicenseRef-Commercial"
    );
    assert!(
        text.contains("SPDX-License-Identifier"),
        "COMMERCIAL_LICENSE.md must carry an SPDX-License-Identifier line"
    );
    assert!(
        text.contains("Grant of rights"),
        "COMMERCIAL_LICENSE.md must state the rights it grants"
    );
    assert!(
        text.len() > 2_000,
        "COMMERCIAL_LICENSE.md is only {} bytes and cannot be a full license",
        text.len()
    );
}

#[test]
fn notice_attributes_the_bgust_ecosystem_and_declares_the_spdx_expression() {
    let text = read_required("NOTICE");

    assert!(
        text.contains("B-GUST Ecosystem"),
        "NOTICE must attribute the B-GUST Ecosystem"
    );
    assert!(
        text.contains("Copyright"),
        "NOTICE must carry a copyright statement"
    );
    assert!(
        text.contains(SPDX_EXPRESSION),
        "NOTICE must declare the SPDX expression {:?}",
        SPDX_EXPRESSION
    );
    assert!(
        text.contains("AGPL-3.0-only") && text.contains("LicenseRef-Commercial"),
        "NOTICE must name both branches of the dual license"
    );
}

#[test]
fn cargo_toml_declares_the_dual_license_expression() {
    let text = read_required("Cargo.toml");
    let declaration = "license = \"AGPL-3.0-only\"".to_string();

    assert!(
        text.lines().any(|line| line.trim() == declaration.as_str()),
        "Cargo.toml must declare exactly `{}`, found:\n{}",
        declaration,
        text
    );
}

#[test]
fn src_tree_contains_no_personal_filesystem_paths() {
    let src = crate_root().join("src");
    assert!(src.is_dir(), "src/ directory is missing from the crate");

    let mut files = Vec::new();
    collect_files(&src, &mut files);
    files.sort();
    assert!(!files.is_empty(), "src/ contains no files to check");

    let mut offenders: Vec<String> = Vec::new();
    for path in &files {
        // Non-UTF-8 sources cannot contain these ASCII path fragments.
        let Ok(content) = fs::read_to_string(path) else {
            continue;
        };
        for fragment in PERSONAL_PATH_FRAGMENTS.iter().copied() {
            if content.contains(fragment) {
                offenders.push(format!("{} contains {:?}", path.display(), fragment));
            }
        }
    }

    assert!(
        offenders.is_empty(),
        "personal filesystem paths found under src/:\n  {}",
        offenders.join("\n  ")
    );
}

#[test]
fn workspace_contains_no_temporary_backup_or_patch_files() {
    let mut files = Vec::new();
    collect_files(&crate_root(), &mut files);

    let mut offenders: Vec<String> = Vec::new();
    for path in files {
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("")
            .to_string();
        let is_stray = name.ends_with(".patch")
            || name.ends_with(".diff")
            || name.ends_with(".bak")
            || name.ends_with(".orig")
            || name.ends_with(".tmp")
            || name.ends_with(".swp")
            || name.ends_with('~')
            || name.starts_with(".#");
        if is_stray {
            offenders.push(path.display().to_string());
        }
    }
    offenders.sort();

    assert!(
        offenders.is_empty(),
        "temporary/backup/patch files left in the workspace:\n  {}",
        offenders.join("\n  ")
    );
}
