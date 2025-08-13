use std::process::Command;

fn main() {
    let output = Command::new("git")
        .args(&["rev-parse", "--short", "HEAD"])
        .output()
        .unwrap_or_else(|_| {
            panic!("Failed to execute git command");
        });

    let git_rev = if output.status.success() {
        String::from_utf8(output.stdout)
            .unwrap_or_else(|_| "unknown".to_string())
            .trim()
            .to_string()
    } else {
        "unknown".to_string()
    };

    println!("cargo:rustc-env=RSPIDER_GIT_REV={}", git_rev);
    println!("cargo:rerun-if-changed=.git/HEAD");
}