// SPDX-License-Identifier: MIT
//! C, Python and Rust programs on both sides of the stand-in of `examples/pair.rs`, and whether
//! the three have the same idea of the interface.

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read};
use std::mem::{offset_of, size_of};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use oxy_link::ffi::{self, oxy_link_options, oxy_link_stats};

#[path = "../examples/frames.rs"]
mod frames;
#[path = "../examples/pair.rs"]
mod pair;

struct Machine {
    dir: PathBuf,
    pair: pair::Pair,
}

impl Drop for Machine {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn machine(name: &str) -> Machine {
    let dir = std::env::temp_dir().join(format!("oxl-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let pair = pair::Pair::start(&dir, 64 << 20).unwrap();
    Machine { dir, pair }
}

fn sdk() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

/// The library as the other languages load it, which cargo built beside this test.
fn library() -> PathBuf {
    let me = std::env::current_exe().unwrap();
    let units = me.ancestors().nth(3).unwrap();
    // An older cargo puts it in `deps`, beside the test; a newer one in a folder of its own.
    let all = std::fs::read_dir(units).unwrap().flatten().map(|d| d.path().join("out/liboxy_link.so")).chain([units.join("../liboxy_link.so")]).chain([me.with_file_name("liboxy_link.so")]);
    let newest = all.filter_map(|p| Some((p.metadata().ok()?.modified().ok()?, p))).max();
    newest.unwrap_or_else(|| panic!("no liboxy_link.so in {}", units.display())).1
}

fn run(m: &Machine, mut c: Command, how: &str, side: &str) -> Child {
    let peer = if side == "host" { m.pair.host.display().to_string() } else { "host".into() };
    c.arg(how).arg(peer).env("OXY_LINK_SOCKET", &m.pair.guest).stdout(Stdio::piped()).spawn().unwrap()
}

/// `make` gives the program; it serves on one side and is used from the other, both ways round.
fn both_ways(m: &Machine, make: &dyn Fn() -> Command) {
    for (a, b, how) in [("host", "guest", "use"), ("guest", "host", "use"), ("host", "guest", "use-vsock"), ("guest", "host", "use-vsock")] {
        let mut server = run(m, make(), "serve", a);
        let mut out = BufReader::new(server.stdout.take().unwrap());
        let mut line = String::new();
        out.read_line(&mut line).unwrap();
        assert_eq!(line, "ready\n");
        let s = run(m, make(), how, b).wait().unwrap();
        assert!(s.success(), "{how} on the {b}: {s}");
        let s = server.wait().unwrap();
        out.read_to_string(&mut line).unwrap();
        assert!(s.success(), "serve on the {a}: {s} {line}");
    }
}

/// Compiles a C file against the header and the library. The library itself has to be found.
fn compile(m: &Machine, file: &str) -> PathBuf {
    let lib = library();
    let program = m.dir.join(Path::new(file).file_stem().unwrap());
    let mut cc = Command::new(std::env::var_os("CC").unwrap_or("cc".into()));
    cc.args(["-std=c99", "-Wall", "-Wextra", "-Werror", "-I"]).arg(sdk().join("include")).arg("-o").arg(&program).arg(sdk().join(file)).arg(&lib);
    cc.arg(format!("-Wl,-rpath,{}", lib.parent().unwrap().display()));
    assert!(cc.status().expect("these tests need a C compiler").success());
    program
}

fn python(file: &str) -> Command {
    let mut p = Command::new("python3");
    p.arg("-B").arg(sdk().join(file)).env("PYTHONPATH", sdk().join("python")).env("OXY_LINK_LIB", library());
    p
}

fn stdout(mut c: Command) -> String {
    let o = c.stderr(Stdio::inherit()).output().unwrap();
    assert!(o.status.success(), "{c:?}: {}", o.status);
    String::from_utf8(o.stdout).unwrap()
}

#[test]
fn c_programs_talk_both_ways() {
    let m = machine("c");
    let program = compile(&m, "tests/c/program.c");
    both_ways(&m, &|| Command::new(&program));
}

#[test]
fn python_has_its_own_tests() {
    let units = std::env::current_exe().unwrap();
    let pair = units.ancestors().find_map(|d| Some(d.join("examples/pair")).filter(|p| p.is_file()));
    let mut p = python("python/tests/test_oxy_link.py");
    if let Some(pair) = pair {
        p.env("OXY_LINK_PAIR", pair);
    }
    assert!(p.status().expect("these tests need python3").success());
}

/// Names after `start` in a text, up to an opening bracket.
fn functions(text: &str, start: &str) -> BTreeSet<String> {
    let names = text.match_indices(start).filter_map(|(i, _)| {
        let rest = &text[i + start.len() - "oxy_link_".len()..];
        let n = rest.find(|c: char| !c.is_ascii_alphanumeric() && c != '_')?;
        rest[n..].starts_with('(').then(|| rest[..n].to_string())
    });
    names.collect()
}

#[test]
fn the_header_the_library_and_python_describe_the_same_interface() {
    let read = |f: &str| std::fs::read_to_string(sdk().join(f)).unwrap();
    let ours = functions(&read("src/ffi.rs"), "extern \"C\" fn oxy_link_");
    assert!(ours.len() > 30, "{ours:?}");
    assert_eq!(functions(&read("include/oxy_link.h"), "oxy_link_"), ours);
    assert_eq!(functions(&read("tests/c/null.c"), "oxy_link_"), ours, "every function is called with NULL");

    let m = machine("null");
    let told = stdout(Command::new(compile(&m, "tests/c/null.c")));
    let mut want = Vec::new();
    macro_rules! layout {
        ($t:ident: $($f:ident)*) => {
            want.push(format!("{} {}", stringify!($t), size_of::<$t>()));
            // SAFETY: plain numbers, all zero is a valid value.
            let v: $t = unsafe { std::mem::zeroed() };
            $(want.push(format!("{}.{} {} {}", stringify!($t), stringify!($f), offset_of!($t, $f), size_of_val(&v.$f)));)*
        };
    }
    layout!(oxy_link_options: size ring_bytes flags buffer_bytes max_message spin_us connect_timeout_ms);
    layout!(oxy_link_stats: path sent received sent_bytes received_bytes sleeps wakes);
    let sorted = |v: Vec<String>| v.into_iter().collect::<BTreeSet<_>>();
    let lines = |t: &str| t.lines().filter(|l| l.starts_with("oxy_link_")).map(String::from).collect::<Vec<_>>();
    assert_eq!(sorted(lines(&told)), sorted(want.clone()));
    let mut p = python("python/tests/test_oxy_link.py");
    p.arg("structures");
    assert_eq!(sorted(lines(&stdout(p))), sorted(want));

    use oxy_link::{Error as E, Refusal, Who};
    let numbers = [
        ("DEFECT", ffi::DEFECT),
        ("OK", 0),
        ("TIMEOUT", E::Timeout.code()),
        ("ENDED", E::Ended { by: Who::Here, why: String::new() }.code()),
        ("REFUSED", E::Refused(Refusal::Full, String::new()).code()),
        ("UNREACHABLE", E::Unreachable(String::new()).code()),
        ("TOO_LARGE", E::TooLarge(String::new()).code()),
        ("UNREAD", E::Unread(0).code()),
        ("CALL_FAILED", E::Call(String::new()).code()),
        ("INVALID", E::Invalid(String::new()).code()),
        ("IO", E::Io(std::io::ErrorKind::Other.into()).code()),
        ("ABI", oxy_link::ABI as i32),
        ("FORCE_VSOCK", ffi::FLAG_FORCE_VSOCK as i32),
        ("BUFFER_BYTES", ffi::FLAG_BUFFERS as i32),
        ("PATH_SHARED", 1),
        ("PATH_VSOCK", 2),
    ];
    let want: BTreeSet<String> = numbers.iter().map(|(n, v)| format!("OXY_LINK_{n} {v}")).collect();
    assert_eq!(told.lines().filter(|l| l.starts_with("OXY_")).map(String::from).collect::<BTreeSet<_>>(), want);
}

/// Every example on one side against every one on the other, both ways round.
#[test]
fn the_examples_of_all_languages_understand_each_other() {
    let m = machine("ex");
    let c = compile(&m, "examples/frames.c");
    let make: [&dyn Fn() -> Command; 2] = [&|| Command::new(&c), &|| python("examples/frames.py")];
    let want = "30 frames, 62208000 bytes over shared";
    let here = m.pair.host.display().to_string();
    for server in make {
        for (a, b) in [("guest", "host"), ("host", "guest")] {
            let mut s = run(&m, server(), "serve", a);
            let mut line = String::new();
            BufReader::new(s.stdout.take().unwrap()).read_line(&mut line).unwrap();
            assert_eq!(line, "ready\n");
            for client in make {
                let o = run(&m, client(), "send", b).wait_with_output().unwrap();
                assert_eq!(String::from_utf8_lossy(&o.stdout).trim(), want);
            }
            if b == "host" {
                assert_eq!(frames::send(&here).unwrap(), want);
            }
            s.kill().unwrap();
            s.wait().unwrap();
        }
    }
    let l = oxy_link::listen(&here, "frames").unwrap();
    let t = std::thread::spawn(move || (0..2).for_each(|_| frames::receive(&l.accept(None).unwrap()).unwrap()));
    for client in make {
        let o = run(&m, client(), "send", "guest").wait_with_output().unwrap();
        assert_eq!(String::from_utf8_lossy(&o.stdout).trim(), want);
    }
    t.join().unwrap();
}
