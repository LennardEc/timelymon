use std::process::{Command, Stdio};

pub(crate) fn run(name: String, options: &[String], error_msg: String) -> String {
    if let Ok(out) = Command::new(name).args(options).stdout(Stdio::piped()).stderr(Stdio::piped()).output() {
        String::from_utf8_lossy(&out.stdout).to_string()
    } else { panic!("{}", error_msg); }
}