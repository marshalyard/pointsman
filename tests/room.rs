//! Sharing the limit on open files.

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::channel;
use std::time::Duration;

use pointsman::config::{load, Config};
use pointsman::room::{open_files_in, Room};
use tempfile::TempDir;

#[test]
fn the_open_file_limit_is_read_from_the_limits_text() {
    let text = "Limit                     Soft Limit           Hard Limit           Units     \n\
                Max cpu time              unlimited            unlimited            seconds   \n\
                Max open files            1024                 524288               files     \n";
    assert_eq!(open_files_in(text), Some(1024));
    let unlimited = text.replace(
        "1024                 524288",
        "unlimited            unlimited",
    );
    assert_eq!(open_files_in(&unlimited), None);
    assert_eq!(open_files_in(""), None);
}

/// As many destinations as `concurrencies`, each with 8 files besides.
fn yaml(concurrencies: &[u32]) -> String {
    let one = |(n, c)| format!("  d{n}: {{ url: 'http://127.0.0.1:1/in', concurrency: {c} }}\n");
    let all: String = concurrencies.iter().enumerate().map(one).collect();
    let empty = if all.is_empty() { " {}" } else { "" };
    format!("destinations:{empty}\n{all}routes: []\n")
}

fn config(concurrencies: &[u32]) -> Config {
    load(&yaml(concurrencies), &|_| None).unwrap()
}

fn connections(open_files: Option<u64>, concurrencies: &[u32]) -> usize {
    let room = Room::new(open_files, &config(concurrencies));
    room.unwrap().connections
}

#[test]
fn connections_and_destinations_share_the_open_files() {
    // 64 are for the rest. Half of the others are kept for destinations, so that some can be added.
    assert_eq!(connections(Some(1024), &[]), 480);
    assert_eq!(connections(Some(1024), &[32]), 480);
    // More of them get more, up to where 16 connections are left.
    assert_eq!(connections(Some(1024), &[32; 20]), 1024 - 64 - 20 * 40);
    assert_eq!(connections(Some(1024), &[92; 9]), 60);
    assert_eq!(connections(Some(1024), &[936]), 16);
    // Never more than the most.
    assert_eq!(connections(Some(1 << 20), &[32]), 4096);
    assert_eq!(connections(None, &[1000; 100]), 4096);
    // Enough to answer, however low the limit.
    assert_eq!(connections(Some(0), &[]), 16);
}

#[test]
fn destinations_that_need_too_many_files_are_refused() {
    let refused = |open_files, concurrencies: &[u32]| {
        let room = Room::new(Some(open_files), &config(concurrencies));
        room.expect_err("too many")
    };
    let problem = refused(1024, &[32; 24]);
    for part in ["24 of them", "need 960 ", "limit of 1024", "them 944:"] {
        assert!(problem.contains(part), "{part}: {problem}");
    }
    assert!(!problem.contains("restart"), "{problem}");
    refused(1024, &[937]);
    refused(0, &[1]);
}

#[test]
fn a_reload_gets_no_more_than_was_left_at_the_start() {
    let room = Room::new(Some(1024), &config(&[32])).unwrap();
    // Half of 960, although only one was there.
    assert_eq!(room.check(&config(&[32; 12])), Ok(()));
    let problem = room.check(&config(&[32; 13])).unwrap_err();
    for part in ["13 of them", "need 520 ", "them 480:", "After a restart"] {
        assert!(problem.contains(part), "{part}: {problem}");
    }
    let problem = room.check(&config(&[32; 24])).unwrap_err();
    assert!(!problem.contains("restart"), "{problem}");
    // What connections do not need is for destinations too.
    let room = Room::new(Some(65_536), &config(&[])).unwrap();
    assert_eq!(room.check(&config(&[32; 1534])), Ok(()));
    assert!(room.check(&config(&[32; 1535])).is_err());
    let room = Room::new(None, &config(&[])).unwrap();
    assert_eq!(room.check(&config(&[1000; 1000])), Ok(()));
}

/// Ends with the test, also if that fails.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The program, with a limit on its open files.
fn pointsman(limit: u32, command: &str, config: &std::path::Path) -> Command {
    let mut shell = Command::new("sh");
    shell
        .arg("-c")
        .arg(format!("ulimit -Sn {limit} && exec \"$0\" \"$@\""))
        .args([env!("CARGO_BIN_EXE_pointsman"), command])
        .arg(config);
    shell
}

#[test]
#[cfg_attr(not(target_os = "linux"), ignore = "the limit is only read on Linux")]
fn the_program_refuses_what_does_not_fit() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("config.yaml");
    let write = |count| {
        let data = dir.path().join("data");
        let storage = format!("storage: {{ path: '{}' }}\n", data.display());
        let server = "server: { listen: '127.0.0.1:0' }\n";
        let yaml = format!("{server}{storage}{}", yaml(&vec![32; count]));
        std::fs::write(&path, yaml).unwrap();
    };
    // 192 of 256 are left: four fit when it starts, and two are kept free for.
    write(5);
    for command in ["check", "run"] {
        let output = pointsman(256, command, &path).output().unwrap();
        let said = String::from_utf8(output.stderr).unwrap();
        assert_eq!(output.status.code(), Some(1), "{command}: {said}");
        assert!(said.contains("limit of 256 leaves them 176"), "{said}");
    }
    assert!(!dir.path().join("data").exists(), "nothing was started");
    write(4);
    assert!(pointsman(256, "check", &path)
        .output()
        .unwrap()
        .status
        .success());

    write(1);
    let mut command = pointsman(256, "run", &path);
    let mut running = Running(command.stderr(Stdio::piped()).spawn().unwrap());
    let (line, lines) = channel();
    let stderr = BufReader::new(running.0.stderr.take().unwrap());
    std::thread::spawn(move || stderr.lines().try_for_each(|text| line.send(text.unwrap())));
    let says = |text: &str| loop {
        let said = lines.recv_timeout(Duration::from_secs(20)).expect(text);
        if said.contains(text) {
            return;
        }
        assert!(!said.contains("reloaded"), "instead of `{text}`");
    };
    let reload = || {
        let id = running.0.id().to_string();
        let sent = Command::new("kill").args(["-HUP", &id]).status();
        assert!(sent.unwrap().success());
    };
    says("at most 96 connections");
    write(3);
    reload();
    says("reload refused");
    says("After a restart they fit");
    write(2);
    reload();
    says("reloaded the config");
}
