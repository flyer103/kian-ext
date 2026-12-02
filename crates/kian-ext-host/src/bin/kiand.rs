//! The endpoint daemon binary the out-of-tree suites launch. The wiring lives in
//! the kernel library `kiand`; this target exists so a test beside the host
//! binary resolves `CARGO_BIN_EXE_kiand`.

use std::process::ExitCode;

fn main() -> ExitCode {
    kiand::run_argv(std::env::args().skip(1).collect())
}
