use std::{
    fs,
    panic::{self, AssertUnwindSafe},
    path::{Path, PathBuf},
    process::ExitCode,
};

use clap::{Parser, Subcommand};
use driver::scenario::Scenario;

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a single scenario file
    Run { path: PathBuf },
    /// Run every *.json scenario in a directory
    All {
        #[arg(default_value = concat!(env!("CARGO_MANIFEST_DIR"), "/tests"))]
        dir: PathBuf,
    },
}

fn main() -> ExitCode {
    let ok = match Cli::parse().command {
        Command::Run { path } => run_file(&path),
        Command::All { dir } => run_dir(&dir),
    };

    if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn run_dir(dir: &Path) -> bool {
    let mut paths: Vec<PathBuf> = match fs::read_dir(dir) {
        Ok(entries) => entries
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.extension().is_some_and(|ext| ext == "json"))
            .collect(),
        Err(e) => {
            println!("ERROR {}: {e}", dir.display());
            return false;
        }
    };
    paths.sort();

    let total = paths.len();
    let passed = paths.iter().filter(|p| run_file(p)).count();
    println!("\n{passed}/{total} passed");

    passed == total
}

fn run_file(path: &Path) -> bool {
    let scenario = match Scenario::load(path) {
        Ok(s) => s,
        Err(e) => {
            println!("ERROR {}: {e}", path.display());
            return false;
        }
    };

    // a todo!() or overflow inside a node shouldn't take down `all`
    match panic::catch_unwind(AssertUnwindSafe(|| scenario.run())) {
        Ok(failures) if failures.is_empty() => {
            println!("PASS  {}", scenario.name);
            true
        }
        Ok(failures) => {
            println!("FAIL  {}", scenario.name);
            for f in failures {
                println!("        {f}");
            }
            false
        }
        Err(_) => {
            println!("PANIC {}", scenario.name);
            false
        }
    }
}
