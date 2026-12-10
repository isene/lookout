//! lookout: the server checks of checkup.py, as statuses and graphs.
//!
//! Each server in ~/.lookoutrc gets one ssh connection while lookout is
//! open. It reads the check list (~/.checkup) once, then follows the log
//! (~/.checkup.log), which gains one line per check run, every 5 minutes.
//! On the same connection it lists the services (systemd, and Docker when
//! it runs) once. Nothing runs when lookout is closed.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{BufRead, BufReader, Read};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crust::{style, Crust, Input, Pane};

const HELP: &str = "lookout: server checks as statuses and graphs

Usage: lookout

~/.lookoutrc names the servers, one per line:
    host  <name>  <ssh target>
The name may have spaces; the target is the last word. The target
\"local\" reads this machine's own checks, without ssh.

Each server runs fleet's server/checkup.py from cron. lookout reads its
~/.checkup and follows its ~/.checkup.log over ssh while it is open.
In ~/.checkup a line starting with \"## \" starts a server.
Under each server lookout lists its running and failed services.

Keys: j/k or arrows move, PgUp/PgDn and Home/End jump, Enter or Space
folds and opens, Left/h and Right/l fold and open, t shows 24 hours or
7 days, q quits.";

/// Check runs in a day, one each 5 minutes.
const DAY: usize = 288;
/// Runs kept per check: 7 days.
const KEEP: usize = 7 * DAY;
/// Between the check list and the log in the ssh stream.
const SEP: &str = "@@lookout@@";

const PANEL_BG: u16 = 16;
const HEAD_BG: u16 = 236;
const SEL_BG: u8 = 237;
const OK: u8 = 71;
const WARN: u8 = 214;
const FAIL: u8 = 203;
const DIM: u8 = 245;
const LINE: u8 = 75;

/// One check's result in one run: the number to graph, and what is wrong.
#[derive(Clone, Debug, PartialEq)]
struct Run {
    t: i64,
    value: Option<f64>,
    why: String,
}

#[derive(Clone, Debug, PartialEq)]
enum Item {
    Head(String),
    /// kind, name
    Check(String, String),
    /// A list of services: Services, User services or Containers.
    List(String),
    /// name, state (running, failed, exited), description
    Unit(String, String, String),
    /// A fact about the host, such as ("cpus", "4"), for the top line.
    Fact(String, String),
}

/// Each check of one run: name, number, what is wrong.
type Checks = Vec<(String, Option<f64>, String)>;

enum Msg {
    List(usize, Vec<Item>),
    Runs(usize, i64, Checks),
    Gone(usize, String),
}

struct Host {
    name: String,
    items: Vec<Item>,
    last: i64,
    gone: Option<String>,
}

/// A server at the top of the tree: a "## " heading of any host's
/// ~/.checkup, or a host of ~/.lookoutrc. A heading and a host with the
/// same name are one server, so its checks and its services sit together,
/// whichever host runs the checks.
struct Place {
    title: String,
    /// The host of ~/.lookoutrc that is this server, if any.
    host: Option<usize>,
    checks: Vec<Row>,
    /// Its lists of services, as indexes into `groups`.
    lists: Vec<usize>,
}

/// One list of a host's services.
struct Group {
    title: String,
    kids: Vec<Row>,
}

/// A row of the tree: a server, a list of services, a check or a service.
#[derive(Clone, PartialEq)]
enum Row {
    Place(usize),
    Group(usize),
    Check(usize, String, String),
    /// host, name, state, description, and its kind and colour
    Unit(usize, String, String, String, (&'static str, u8)),
}

fn depth(r: &Row) -> usize {
    match r {
        Row::Place(_) => 0,
        Row::Group(_) | Row::Check(..) => 1,
        Row::Unit(..) => 2,
    }
}

/// A server's name without the symbol in front, in small letters.
fn bare(title: &str) -> String {
    title.trim_start_matches(|c: char| !c.is_alphanumeric()).to_lowercase()
}

/// The server called `title`, made if new. A heading's title, with its
/// symbol, wins over a host's plain name.
fn place_of(places: &mut Vec<Place>, title: &str, heading: bool) -> usize {
    if let Some(pi) = places.iter().position(|p| bare(&p.title) == bare(title)) {
        if heading {
            places[pi].title = title.to_string();
        }
        return pi;
    }
    places.push(Place { title: title.to_string(), host: None, checks: Vec::new(), lists: Vec::new() });
    places.len() - 1
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum State {
    Unknown,
    Fine,
    /// Works now, but failed in the last 24 hours.
    Shaky,
    Failing,
}

fn check_state(runs: Option<&VecDeque<Run>>) -> State {
    let Some(last) = runs.and_then(|q| q.back()) else {
        return State::Unknown;
    };
    if !last.why.is_empty() {
        return State::Failing;
    }
    let q = runs.unwrap();
    let shaky = q.iter().rev().take_while(|r| r.t > last.t - 86400).any(|r| !r.why.is_empty());
    if shaky {
        State::Shaky
    } else {
        State::Fine
    }
}

fn color(s: State) -> u8 {
    match s {
        State::Unknown => DIM,
        State::Fine => OK,
        State::Shaky => WARN,
        State::Failing => FAIL,
    }
}

/// A server's colour and note: red when every check fails, amber when
/// some do, green when none do.
fn group_state(states: &[State]) -> (u8, String) {
    let known = states.iter().filter(|s| **s != State::Unknown).count();
    let failing = states.iter().filter(|s| **s == State::Failing).count();
    match (known, failing) {
        (0, _) => (DIM, String::new()),
        (k, f) if f == k => (FAIL, "down".into()),
        (_, 0) => (OK, String::new()),
        (_, f) => (WARN, format!("{f} down")),
    }
}

fn unit_state(state: &str) -> State {
    match state {
        "running" => State::Fine,
        "failed" | "restarting" | "dead" => State::Failing,
        _ => State::Unknown,
    }
}

/// A service line, as systemctl's plain list prints it:
/// "name.service loaded active running Description".
fn parse_unit(line: &str) -> Option<Item> {
    let mut f = line.split_whitespace().skip_while(|w| *w == "●");
    let name = f.next()?.trim_end_matches(".service").to_string();
    let state = f.nth(2)?.to_string();
    Some(Item::Unit(name, state, f.collect::<Vec<_>>().join(" ")))
}

/// Kinds of services, each with its colour, found by a word in the name.
/// The first match wins, so "systemd-networkd" is network, not system.
/// Green, amber and red stay for the dots, which show the state.
const KINDS: &[(&str, u8, &[&str])] = &[
    ("web server", 81, &["apache", "nginx", "caddy", "httpd", "haproxy", "traefik", "fcgiwrap", "php"]),
    ("database", 176, &["postgres", "mysql", "mariadb", "redis", "mongo", "memcache", "influx"]),
    (
        "network",
        111,
        &["network", "resolve", "wpa_supplicant", "modem", "dhcp", "avahi", "ntp", "timesync", "chrony", "bluetooth", "tailscale", "vpn", "ppp"],
    ),
    ("access", 146, &["ssh", "fail2ban", "polkit", "ufw", "apparmor", "accounts-daemon", "login", "getty", "keyring", "gpg-agent"]),
    ("hardware", 144, &["udisk", "upower", "thermald", "acpi", "bolt", "fwupd", "tlp", "power", "rtkit", "multipath", "irqbalance", "smartd", "udev"]),
    ("sound and desktop", 219, &["pipewire", "wireplumber", "pulse", "xdg-", "dconf", "gvfs", "portal"]),
    ("packages", 109, &["snap", "unattended-upgrade", "packagekit", "apt"]),
    ("system", 247, &["systemd", "dbus", "cron", "atd", "syslog", "journal", "user@"]),
];
/// The owner's own services, in gold and bold.
const APP_COLOR: u8 = 222;
const CONTAINER_COLOR: u8 = 117;

/// A service's kind and colour: an app, a container, or by its name.
fn kind_of(list: &str, name: &str) -> (&'static str, u8) {
    match list {
        APPS => ("app", APP_COLOR),
        "Containers" => ("container", CONTAINER_COLOR),
        _ => {
            let n = name.to_lowercase();
            KINDS
                .iter()
                .find(|(_, _, words)| words.iter().any(|w| n.contains(w)))
                .map_or(("service", 252), |(k, c, _)| (*k, *c))
        }
    }
}

/// The list of the services the server's owner made, which comes first.
const APPS: &str = "Apps";

/// The ~/.checkup lines that are checks, and the "## " headings. After
/// them, each "@@ " line starts a list of services, "@@ Facts" the host's
/// facts, and "@@ Own" the unit files made by hand. Services with such a file move to the Apps list;
/// an empty list is left out.
fn parse_list(text: &str) -> Vec<Item> {
    let mut out = Vec::new();
    let mut lists: Vec<(String, Vec<Item>)> = Vec::new();
    let mut own = HashSet::new();
    for line in text.lines() {
        if let Some(h) = line.strip_prefix("@@ ") {
            lists.push((h.trim().to_string(), Vec::new()));
            continue;
        }
        match lists.last_mut() {
            Some((h, _)) if h == "Own" => {
                own.insert(line.trim().trim_end_matches(".service").to_string());
                continue;
            }
            Some((h, _)) if h == "Facts" => {
                match line.trim().split_once(' ') {
                    // The time since boot becomes the time of boot, so it stays true.
                    Some(("up", v)) => {
                        let up = v.parse::<f64>().unwrap_or(0.0) as i64;
                        out.push(Item::Fact("boot".into(), (now() - up).to_string()));
                    }
                    Some((k, v)) => out.push(Item::Fact(k.into(), v.trim().into())),
                    None => {}
                }
                continue;
            }
            Some((_, units)) => {
                units.extend(parse_unit(line));
                continue;
            }
            None => {}
        }
        if let Some(h) = line.strip_prefix("## ") {
            out.push(Item::Head(h.trim().to_string()));
            continue;
        }
        let f: Vec<&str> = line.split_whitespace().collect();
        if f.len() >= 3 && ["proc", "url", "disk", "cert", "fresh"].contains(&f[0]) {
            out.push(Item::Check(f[0].to_string(), f[1].to_string()));
        }
    }
    // A template's file, "name@.service", makes each "name@x" its own.
    let mine = |u: &Item| match u {
        Item::Unit(n, ..) => own.contains(n) || n.split_once('@').is_some_and(|(p, _)| own.contains(&format!("{p}@"))),
        _ => false,
    };
    let mut apps: Vec<Item> = Vec::new();
    for (_, units) in &mut lists {
        let (a, rest): (Vec<Item>, Vec<Item>) = units.drain(..).partition(|u| mine(u));
        apps.extend(a);
        *units = rest;
    }
    apps.sort_by_key(|u| match u {
        Item::Unit(n, ..) => n.clone(),
        _ => String::new(),
    });
    lists.insert(0, (APPS.to_string(), apps));
    for (h, units) in lists.into_iter().filter(|(_, u)| !u.is_empty()) {
        out.push(Item::List(h));
        out.extend(units);
    }
    out
}

/// One log line: the time, then "name=value=why" per check, tab apart.
fn parse_run(line: &str) -> Option<(i64, Checks)> {
    let mut f = line.split('\t');
    let t = f.next()?.parse().ok()?;
    let checks = f
        .filter_map(|x| {
            let mut p = x.splitn(3, '=');
            let name = p.next()?.to_string();
            let value = p.next()?.parse().ok();
            Some((name, value, p.next().unwrap_or("").to_string()))
        })
        .collect();
    Some((t, checks))
}

fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

/// "4 min", "3 h", "2 d".
fn span(secs: i64) -> String {
    match secs.max(0) {
        s if s < 5400 => format!("{} min", (s + 30) / 60),
        s if s < 2 * 86400 => format!("{} h", (s + 1800) / 3600),
        s => format!("{} d", (s + 43200) / 86400),
    }
}

/// "just now", "4 min ago", "3 h ago", "2 d ago".
fn ago(secs: i64) -> String {
    if secs < 90 {
        return "just now".into();
    }
    format!("{} ago", span(secs))
}

/// Bytes as "512 MB", "1.9 GB" or "24 GB".
fn size(bytes: f64) -> String {
    let names = ["B", "kB", "MB", "GB", "TB", "PB"];
    let (mut v, mut i) = (bytes, 0);
    while v >= 1024.0 && i < names.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if v < 10.0 && i > 0 {
        format!("{v:.1} {}", names[i])
    } else {
        format!("{v:.0} {}", names[i])
    }
}

/// A host's facts for the top line, the most wanted first, so a narrow
/// line loses the least.
fn facts_of(items: &[Item]) -> Vec<String> {
    let get = |k: &str| {
        items.iter().find_map(|it| match it {
            Item::Fact(f, v) if f == k && !v.is_empty() => Some(v.as_str()),
            _ => None,
        })
    };
    let num = |s: &str| s.parse::<f64>().ok();
    let mut out = Vec::new();
    if let Some(n) = get("cpus").and_then(|v| v.parse::<u32>().ok()) {
        out.push(format!("{n} CPU{}", if n == 1 { "" } else { "s" }));
    }
    if let Some(kb) = get("ram").and_then(num) {
        out.push(format!("{} RAM", size(kb * 1024.0)));
    }
    if let Some((kb, used)) = get("disk").and_then(|v| v.split_once(' ')).and_then(|(k, u)| Some((num(k)?, u))) {
        out.push(format!("{} disk, {used} used", size(kb * 1024.0)));
    }
    if let Some(os) = get("os") {
        out.push(os.to_string());
    }
    if let Some(boot) = get("boot").and_then(|v| v.parse::<i64>().ok()) {
        out.push(format!("up {}", span(now() - boot)));
    }
    // The link speed in Mbit/s (-1 where the card does not tell), then
    // the bytes in and out since boot.
    if let Some(&[speed, rx, tx]) = get("net").map(|v| v.split_whitespace().filter_map(num).collect::<Vec<_>>()).as_deref() {
        let link = match speed {
            s if s >= 1000.0 => format!("{} Gbit/s link, ", s / 1000.0),
            s if s > 0.0 => format!("{s} Mbit/s link, "),
            _ => String::new(),
        };
        out.push(format!("{link}{} in, {} out since boot", size(rx), size(tx)));
    }
    if let Some(k) = get("kernel") {
        out.push(format!("kernel {}", k.trim_end_matches("-generic")));
    }
    out
}

fn unit(kind: &str, v: f64) -> String {
    match kind {
        "url" => format!("{v:.0} ms"),
        "disk" => format!("{v:.0}%"),
        "cert" => format!("{v:.0} days"),
        "fresh" => format!("{v:.1} h"),
        _ => format!("{v}"),
    }
}

fn what(kind: &str) -> &'static str {
    match kind {
        "url" => "answer time in ms",
        "disk" => "disk use in percent",
        "cert" => "days left on the certificate",
        "fresh" => "age of the newest file in hours",
        _ => "process",
    }
}

/// Cut or pad to exactly `w` characters.
fn fit(s: &str, w: usize) -> String {
    let mut out: String = s.chars().take(w).collect();
    let n = out.chars().count();
    out.extend(std::iter::repeat_n(' ', w - n));
    out
}

/// Cut or pad a line with colours to `w` characters on screen.
fn fit_ansi(s: &str, w: usize) -> String {
    let n = crust::strip_ansi(s).chars().count();
    if n > w {
        return fit(&crust::strip_ansi(s), w);
    }
    format!("{s}{}", " ".repeat(w - n))
}

/// A title in bold and its colour, with a note after it.
fn label(title: &str, c: u8, note: &str) -> String {
    let text = if note.is_empty() { title.to_string() } else { format!("{title}  {note}") };
    style::fg(&style::bold(&text), c)
}

/// A check or service row, `indent` spaces in: its dot, its name in `nw`
/// characters and colour `nc` (an app's in bold), and its latest news.
fn leaf(state: State, name: &str, nc: Option<u8>, nw: usize, indent: usize, text: &str, w: usize) -> String {
    let mut text = fit(text, w.saturating_sub(indent + nw + 3));
    if state != State::Fine && state != State::Shaky {
        text = style::fg(&text, color(state));
    }
    let mark = if state == State::Unknown { "○" } else { "●" };
    let mut name = fit(name, nw);
    if let Some(c) = nc {
        name = style::fg(&if c == APP_COLOR { style::bold(&name) } else { name }, c);
    }
    format!("{}{} {name} {text}", " ".repeat(indent), style::fg(mark, color(state)))
}

/// The rows of the list from `first` that fit in `vis`, keeping `sel` in view.
fn window(sel: usize, n: usize, vis: usize) -> std::ops::Range<usize> {
    if n <= vis {
        return 0..n;
    }
    let start = sel.saturating_sub(vis / 2).min(n - vis);
    start..start + vis
}

/// At most `n` values: the average of each slice, one per dot across.
fn squeeze(values: &[f64], n: usize) -> Vec<f64> {
    if values.len() <= n || n == 0 {
        return values.to_vec();
    }
    (0..n)
        .map(|i| {
            let part = &values[i * values.len() / n..(i + 1) * values.len() / n];
            part.iter().sum::<f64>() / part.len().max(1) as f64
        })
        .collect()
}

/// One cell per slice of the runs: red when a run in it failed, else green.
fn strip(runs: &[&Run], w: usize) -> String {
    let n = runs.len();
    let mut out = String::new();
    for c in 0..w {
        let lo = c * n / w.max(1);
        let hi = ((c + 1) * n / w.max(1)).max(lo + 1).min(n);
        if lo >= n {
            out.push(' ');
            continue;
        }
        let bad = runs[lo..hi].iter().any(|r| !r.why.is_empty());
        out.push_str(&style::fg("█", if bad { FAIL } else { OK }));
    }
    out
}

/// The command that reads a server's checks: ssh, or a shell for "local".
fn reader(target: &str, cmd: &str) -> Command {
    if target == "local" {
        let mut c = Command::new("sh");
        c.arg("-c").arg(cmd).current_dir(std::env::var("HOME").unwrap_or_default());
        return c;
    }
    let mut c = Command::new("ssh");
    c.args(["-o", "BatchMode=yes", "-o", "ServerAliveInterval=60", "-o", "LogLevel=ERROR"])
        .arg(target)
        .arg(cmd);
    c
}

/// The shell line that prints a server's check list, its facts (all read
/// from /proc and /sys but the CPU count, the disk and the system name)
/// and its services, then follows its log. The unit files made by hand mark the owner's own
/// services (snap makes its files there too, so they are left out).
/// Docker is asked only when it runs, so the list
/// never starts it. Ubuntu's own `tail` (uutils) wakes about once a
/// second while it waits; GNU tail, called `gnutail` there, sleeps until
/// the file changes. A server with no log (no checks, only services)
/// gets a plain sleep, since tail -F looks for a missing file each second.
fn follow_cmd() -> String {
    let units = "list-units --type=service --state=running,failed --no-legend --plain 2>/dev/null";
    format!(
        "cat .checkup; echo; \
         echo '@@ Facts'; {{ echo \"cpus $(nproc)\"; \
         while read -r k v _; do [ \"$k\" = MemTotal: ] && echo \"ram $v\" && break; done < /proc/meminfo; \
         df -kP / | {{ read -r _; read -r _ s _ _ p _; echo \"disk $s $p\"; }}; \
         (. /etc/os-release; echo \"os $PRETTY_NAME\"); \
         read -r k < /proc/sys/kernel/osrelease; echo \"kernel $k\"; \
         read -r u _ < /proc/uptime; echo \"up $u\"; \
         while read -r i d _; do [ \"$d\" = 00000000 ] && break; done < /proc/net/route; \
         read -r s < /sys/class/net/$i/speed; read -r rx < /sys/class/net/$i/statistics/rx_bytes; \
         read -r tx < /sys/class/net/$i/statistics/tx_bytes; echo \"net ${{s:--1}} $rx $tx\"; }} 2>/dev/null; \
         echo '@@ Own'; find /etc/systemd/system .config/systemd/user -maxdepth 1 -type f \
         -name '*.service' ! -name 'snap.*' -printf '%f\\n' 2>/dev/null; \
         echo '@@ Services'; systemctl {units}; \
         echo '@@ User services'; systemctl --user {units}; \
         echo '@@ Containers'; systemctl is-active -q docker 2>/dev/null && \
         docker ps -a --format '{{{{.Names}}}} - - {{{{.State}}}} {{{{.Image}}}}, {{{{.Status}}}}' 2>/dev/null; \
         echo {SEP}; \
         [ -e .checkup.log ] || exec sleep 2147483647; \
         exec $(command -v gnutail || echo tail) -n {KEEP} -F .checkup.log 2>/dev/null"
    )
}

/// A thread's way to the screen: the message, and a wake for the key
/// wait, so lookout draws a line when it comes and sleeps until then.
struct Tx(Sender<Msg>, Option<crust::Waker>);

impl Tx {
    fn send(&self, m: Msg) -> Result<(), std::sync::mpsc::SendError<Msg>> {
        let sent = self.0.send(m);
        if let Some(w) = &self.1 { w.wake(); }
        sent
    }
}

/// Follow one server: its check list once, then each new log line.
/// A lost connection is tried again a minute later.
fn follow(i: usize, target: String, tx: Tx, slot: Arc<Mutex<Option<Child>>>) {
    let cmd = follow_cmd();
    loop {
        let spawned = reader(&target, &cmd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn();
        let mut child = match spawned {
            Ok(c) => c,
            Err(e) => {
                let _ = tx.send(Msg::Gone(i, e.to_string()));
                return;
            }
        };
        let out = child.stdout.take();
        let mut err = child.stderr.take();
        *slot.lock().unwrap() = Some(child);
        let mut list = String::new();
        let mut in_log = false;
        for line in BufReader::new(out.unwrap()).lines().map_while(Result::ok) {
            let sent = if in_log {
                match parse_run(&line) {
                    Some((t, checks)) => tx.send(Msg::Runs(i, t, checks)),
                    None => Ok(()),
                }
            } else if line == SEP {
                in_log = true;
                tx.send(Msg::List(i, parse_list(&list)))
            } else {
                list.push_str(&line);
                list.push('\n');
                Ok(())
            };
            if sent.is_err() {
                return; // lookout is closing
            }
        }
        let mut why = String::new();
        if let Some(e) = err.as_mut() {
            let _ = e.read_to_string(&mut why);
        }
        if let Some(mut c) = slot.lock().unwrap().take() {
            let _ = c.wait();
        }
        let why = why.lines().next().unwrap_or("the connection closed").to_string();
        if tx.send(Msg::Gone(i, why)).is_err() {
            return;
        }
        std::thread::sleep(Duration::from_secs(60));
    }
}

struct App {
    hosts: Vec<Host>,
    runs: HashMap<(usize, String), VecDeque<Run>>,
    places: Vec<Place>,
    groups: Vec<Group>,
    rows: Vec<Row>,
    sel: usize,
    days: i64,
    top: Pane,
    list: Pane,
    /// The keys and the version, at the bottom like the other Fe2O3 apps.
    foot: Pane,
    graph: Pane,
    graph_sig: String,
    rx: Receiver<Msg>,
    /// What the server threads wake the key wait with. None where the
    /// system has no such thing; lookout then looks on a timer.
    wake: Option<crust::Wake>,
    children: Vec<Arc<Mutex<Option<Child>>>>,
    /// The open branches. Everything starts folded.
    open: HashSet<String>,
}

impl App {
    fn new(servers: Vec<(String, String)>) -> App {
        let (tx, rx) = channel();
        let wake = crust::Wake::new();
        let mut hosts = Vec::new();
        let mut children = Vec::new();
        for (i, (name, target)) in servers.into_iter().enumerate() {
            let slot = Arc::new(Mutex::new(None));
            children.push(slot.clone());
            let tx = Tx(tx.clone(), wake.as_ref().map(|w| w.waker()));
            std::thread::spawn(move || follow(i, target, tx, slot));
            hosts.push(Host { name, items: Vec::new(), last: 0, gone: None });
        }
        let blank = || Pane::new(1, 1, 1, 1, 252, PANEL_BG);
        let mut app = App {
            hosts,
            runs: HashMap::new(),
            places: Vec::new(),
            groups: Vec::new(),
            rows: Vec::new(),
            sel: 0,
            days: 1,
            top: blank(),
            list: blank(),
            foot: blank(),
            graph: blank(),
            graph_sig: String::new(),
            rx,
            wake,
            children,
            open: HashSet::new(),
        };
        app.layout();
        app.rebuild_rows();
        app
    }

    fn layout(&mut self) {
        let (cols, rows) = Crust::terminal_size();
        let lw = (cols / 3).clamp(30, 46).min(cols.saturating_sub(20).max(10));
        let mk = |x, y, w: u16, h: u16, bg| {
            let mut p = Pane::new(x, y, w.max(1), h.max(1), 252, bg);
            p.wrap = false;
            p.scroll = false;
            p
        };
        self.top = mk(1, 1, cols, 1, HEAD_BG);
        self.list = mk(1, 2, lw, rows.saturating_sub(2), PANEL_BG);
        self.graph = mk(lw + 2, 2, cols.saturating_sub(lw + 1), rows.saturating_sub(2), PANEL_BG);
        self.foot = mk(1, rows, cols, 1, HEAD_BG);
        self.graph_sig.clear();
        Crust::clear_screen();
    }

    fn take(&mut self, m: Msg) {
        match m {
            Msg::List(i, items) => {
                self.hosts[i].items = items;
                self.hosts[i].gone = None;
                self.rebuild_rows();
            }
            Msg::Runs(i, t, checks) => {
                self.hosts[i].last = self.hosts[i].last.max(t);
                for (name, value, why) in checks {
                    let q = self.runs.entry((i, name)).or_default();
                    if q.back().is_some_and(|r| r.t >= t) {
                        continue; // a reconnect sends the old lines again
                    }
                    q.push_back(Run { t, value, why });
                    if q.len() > KEEP {
                        q.pop_front();
                    }
                }
            }
            Msg::Gone(i, why) => self.hosts[i].gone = Some(why),
        }
    }

    /// The tree: each server, its checks, and its lists of services.
    fn rebuild_rows(&mut self) {
        let keep = self.rows.get(self.sel).cloned();
        self.places.clear();
        self.groups.clear();
        for (i, h) in self.hosts.iter().enumerate() {
            let home = place_of(&mut self.places, &h.name, false);
            self.places[home].host = Some(i);
            // Checks above the first heading are the host's own.
            let mut at = home;
            for it in &h.items {
                match it {
                    Item::Head(t) => at = place_of(&mut self.places, t, true),
                    Item::Check(k, n) => self.places[at].checks.push(Row::Check(i, k.clone(), n.clone())),
                    Item::List(t) => {
                        self.groups.push(Group { title: t.clone(), kids: Vec::new() });
                        self.places[home].lists.push(self.groups.len() - 1);
                    }
                    Item::Unit(n, st, d) => {
                        if let Some(g) = self.groups.last_mut() {
                            let kind = kind_of(&g.title, n);
                            g.kids.push(Row::Unit(i, n.clone(), st.clone(), d.clone(), kind));
                        }
                    }
                    Item::Fact(..) => {}
                }
            }
        }
        self.rows.clear();
        for pi in 0..self.places.len() {
            self.rows.push(Row::Place(pi));
            if !self.is_open(&Row::Place(pi)) {
                continue;
            }
            self.rows.extend(self.places[pi].checks.iter().cloned());
            for gi in self.places[pi].lists.clone() {
                self.rows.push(Row::Group(gi));
                if self.is_open(&Row::Group(gi)) {
                    self.rows.extend(self.groups[gi].kids.iter().cloned());
                }
            }
        }
        let last = self.rows.len().saturating_sub(1);
        self.sel = keep.and_then(|k| self.rows.iter().position(|r| *r == k)).unwrap_or(self.sel.min(last));
    }

    /// A branch's name in `open`.
    fn fold_key(&self, r: &Row) -> Option<String> {
        match r {
            Row::Place(pi) => Some(bare(&self.places[*pi].title)),
            Row::Group(gi) => {
                let pi = self.places.iter().position(|p| p.lists.contains(gi))?;
                Some(format!("{}\t{}", bare(&self.places[pi].title), self.groups[*gi].title))
            }
            _ => None,
        }
    }

    fn is_open(&self, r: &Row) -> bool {
        self.fold_key(r).is_some_and(|k| self.open.contains(&k))
    }

    /// Open or fold the chosen branch.
    fn set_open(&mut self, open: bool) {
        let Some(k) = self.rows.get(self.sel).and_then(|r| self.fold_key(r)) else {
            return;
        };
        if open {
            self.open.insert(k);
        } else {
            self.open.remove(&k);
        }
        self.rebuild_rows();
    }

    fn toggle(&mut self) {
        let open = self.rows.get(self.sel).is_some_and(|r| self.is_open(r));
        self.set_open(!open);
    }

    /// Fold the chosen branch; on a check, a service or a folded branch,
    /// fold the branch above it and choose that.
    fn left(&mut self) {
        let Some(r) = self.rows.get(self.sel).cloned() else { return };
        if !self.is_open(&r) {
            match self.rows[..self.sel].iter().rposition(|x| depth(x) < depth(&r)) {
                Some(p) => self.sel = p,
                None => return,
            }
        }
        self.set_open(false);
    }

    /// Move the choice by `step` rows, stopping at the first and last.
    fn move_sel(&mut self, step: isize) {
        let last = self.rows.len().saturating_sub(1) as isize;
        self.sel = (self.sel as isize + step).clamp(0, last) as usize;
    }

    fn last_run(&self, host: usize, name: &str) -> Option<&Run> {
        self.runs.get(&(host, name.to_string())).and_then(|q| q.back())
    }

    fn state(&self, host: usize, name: &str) -> State {
        check_state(self.runs.get(&(host, name.to_string())))
    }

    /// Whether host `h` runs an app called `name`, so a process check of
    /// it gets the app's colour.
    /// A check named after an app of its server, such as "shop" or "shop-tls".
    fn is_app(&self, check: &Row, name: &str) -> bool {
        let name = name.strip_suffix("-tls").unwrap_or(name);
        let place = self.places.iter().find(|p| p.checks.contains(check));
        place.into_iter().flat_map(|p| &p.lists).flat_map(|&g| &self.groups[g].kids)
            .any(|r| matches!(r, Row::Unit(_, n, .., ("app", _)) if n == name))
    }

    /// A check's or service's state; unknown while its host gives no answer.
    fn kid_state(&self, r: &Row) -> State {
        match r {
            Row::Check(h, _, _) | Row::Unit(h, ..) if self.hosts[*h].gone.is_some() => State::Unknown,
            Row::Check(h, _, n) => self.state(*h, n),
            Row::Unit(_, _, st, ..) => unit_state(st),
            _ => State::Unknown,
        }
    }

    /// A list's title in its colour, with "down" or "2 down" after it.
    fn group_label(&self, gi: usize) -> String {
        let g = &self.groups[gi];
        let (c, note) = group_state(&g.kids.iter().map(|r| self.kid_state(r)).collect::<Vec<_>>());
        label(&g.title, c, &note)
    }

    /// A server's title in its colour: red with "no connection" when it is
    /// a host that gives no answer.
    fn place_label(&self, pi: usize) -> String {
        let p = &self.places[pi];
        let (c, note) = if p.host.is_some_and(|i| self.hosts[i].gone.is_some()) {
            (FAIL, "no connection".to_string())
        } else {
            let units = p.lists.iter().flat_map(|&gi| &self.groups[gi].kids);
            group_state(&p.checks.iter().chain(units).map(|r| self.kid_state(r)).collect::<Vec<_>>())
        };
        label(&p.title, c, &note)
    }

    /// The server of the chosen row: the nearest server row above it.
    fn chosen_place(&self) -> Option<usize> {
        self.rows.get(..=self.sel)?.iter().rev().find_map(|r| match r {
            Row::Place(pi) => Some(*pi),
            _ => None,
        })
    }

    /// The top line: the chosen server in its colour, its facts, and when
    /// the checks last came. Facts drop off the end until the line fits.
    fn render_top(&mut self) {
        let mut head = vec![style::bold(" lookout")];
        let mut facts = Vec::new();
        if let Some(pi) = self.chosen_place() {
            head.push(self.place_label(pi));
            if let Some(h) = self.places[pi].host {
                facts = facts_of(&self.hosts[h].items);
            }
        }
        // A host with only services never sends a run, so it has no say.
        let checked = self.hosts.iter().filter(|h| h.items.iter().any(|it| matches!(it, Item::Check(..))));
        let note = if self.hosts.iter().any(|h| h.items.is_empty() && h.gone.is_none()) {
            "connecting".to_string()
        } else {
            match checked.map(|h| h.last).min() {
                Some(0) => "connecting".to_string(),
                Some(last) => format!("updated {}", ago(now() - last)),
                None => String::new(),
            }
        };
        let w = self.top.w as usize;
        loop {
            let mut parts = head.clone();
            if !facts.is_empty() {
                parts.push(facts.join(&style::fg(" · ", DIM)));
            }
            parts.push(style::fg(&note, DIM));
            let line = parts.join("    ");
            if facts.is_empty() || crust::strip_ansi(&line).chars().count() <= w {
                self.top.say(&line);
                break;
            }
            facts.pop();
        }
        let keys = " j/k:Move  PgUp/PgDn/Home/End:Jump  Enter/←/→:Fold  t:24h/7d  q:Quit";
        self.foot.say(&crust::with_version(&style::fg(keys, DIM), self.foot.w as usize, "lookout", env!("CARGO_PKG_VERSION")));
    }

    fn render_list(&mut self) {
        let w = self.list.w as usize;
        let range = window(self.sel, self.rows.len(), self.list.h as usize);
        let mut lines = Vec::new();
        for r in range {
            let row = &self.rows[r];
            let arrow = style::fg(if self.is_open(row) { "▾" } else { "▸" }, DIM);
            let line = match row {
                Row::Place(pi) => format!(" {arrow} {}", self.place_label(*pi)),
                Row::Group(gi) => {
                    let n = style::fg(&format!("  {}", self.groups[*gi].kids.len()), DIM);
                    format!("   {arrow} {}{n}", self.group_label(*gi))
                }
                Row::Check(h, kind, name) => {
                    let state = self.state(*h, name);
                    let text = match self.last_run(*h, name) {
                        None => "no runs yet".to_string(),
                        Some(run) if !run.why.is_empty() => run.why.clone(),
                        Some(run) => run.value.map(|v| unit(kind, v)).unwrap_or("running".into()),
                    };
                    let nc = self.is_app(row, name).then_some(APP_COLOR);
                    leaf(state, name, nc, 14, 3, &text, w)
                }
                Row::Unit(_, name, st, desc, (_, c)) => {
                    let state = unit_state(st);
                    leaf(state, name, Some(*c), 18, 5, if state == State::Fine { desc } else { st }, w)
                }
            };
            let line = fit_ansi(&line, w);
            lines.push(if r == self.sel { style::bg(&line, SEL_BG) } else { line });
        }
        self.list.set_text(&lines.join("\n"));
        self.list.refresh();
    }

    fn render_graph(&mut self) {
        let row = self.rows.get(self.sel).cloned();
        let Some(Row::Check(h, kind, name)) = row else {
            self.graph_sig.clear();
            let text = match row {
                Some(Row::Unit(h, name, st, desc, (kind, c))) => format!(
                    "{}  {}  {}\n\n{desc}\n\n{}",
                    style::fg(&style::bold(&name), c),
                    style::fg(kind, c),
                    style::fg(&format!("{st} on {}", self.hosts[h].name), color(unit_state(&st))),
                    style::fg("lookout lists the services when it connects.", DIM)
                ),
                Some(r) => style::fg(if self.is_open(&r) { "Enter folds it." } else { "Enter opens it." }, DIM),
                None => String::new(),
            };
            self.graph.set_text(&text);
            self.graph.refresh();
            return;
        };
        let since = now() - self.days * 86400;
        let runs: Vec<&Run> = self
            .runs
            .get(&(h, name.clone()))
            .map(|q| q.iter().filter(|r| r.t >= since).collect())
            .unwrap_or_default();
        let w = self.graph.w as usize;
        let rows = self.graph.h as usize;
        let sig = format!("{h} {name} {} {} {w} {rows}", self.days, runs.last().map_or(0, |r| r.t));
        if sig == self.graph_sig {
            return;
        }
        self.graph_sig = sig;
        let span = if self.days == 1 { "the last 24 hours" } else { "the last 7 days" };
        let mut lines = vec![
            format!("{}  {}", style::bold(&name), style::fg(&format!("{}, {span}", what(&kind)), DIM)),
            String::new(),
        ];
        let values: Vec<f64> = runs.iter().filter_map(|r| r.value).collect();
        let chart_h = rows.saturating_sub(8).max(3);
        let mut label_w = 0;
        if values.len() >= 2 {
            let mut line = plot::Line::new(w.saturating_sub(1), chart_h);
            line.add(&squeeze(&values, w * 2), LINE, None);
            let top = values.iter().cloned().fold(0.0, f64::max);
            line.y_range(0.0, if kind == "disk" { 100.0 } else { top * 1.15 });
            let chart = line.render();
            label_w = chart.lines().next().and_then(|l| l.find(['┤', '│'])).map_or(0, |b| l_chars(&chart, b));
            lines.extend(chart.lines().map(String::from));
        } else if kind == "proc" {
            lines.push(style::fg("A process check has no number to draw; the strip shows when it ran.", DIM));
        } else {
            lines.push(style::fg("Too few runs to draw yet.", DIM));
        }
        let sw = w.saturating_sub(label_w + 1).max(1);
        lines.push(String::new());
        lines.push(format!("{}{}", " ".repeat(label_w), strip(&runs, sw)));
        let left = runs.first().map_or(String::new(), |r| ago(now() - r.t));
        let gap = sw.saturating_sub(left.chars().count() + 3);
        lines.push(style::fg(&format!("{}{left}{}now", " ".repeat(label_w), " ".repeat(gap)), DIM));
        lines.push(String::new());
        let failed = runs.iter().filter(|r| !r.why.is_empty()).count();
        let mut sum = Vec::new();
        if let Some(v) = runs.last().and_then(|r| r.value) {
            sum.push(format!("now {}", unit(&kind, v)));
        }
        if !values.is_empty() {
            let lo = values.iter().cloned().fold(f64::INFINITY, f64::min);
            let hi = values.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
            sum.push(format!("low {}", unit(&kind, lo)));
            sum.push(format!("high {}", unit(&kind, hi)));
        }
        sum.push(format!("failed {failed} of {} runs", runs.len()));
        lines.push(sum.join("    "));
        if let Some(r) = runs.last().filter(|r| !r.why.is_empty()) {
            lines.push(style::fg(&format!("Now: {}", r.why), FAIL));
        }
        self.graph.set_text(&lines.join("\n"));
        self.graph.refresh();
    }

    fn render(&mut self) {
        self.render_top();
        self.render_list();
        self.render_graph();
    }

    fn run(&mut self) {
        self.render();
        let mut minute = now() / 60;
        loop {
            // A key, a line from a server, or the next minute (the "ago"
            // times) wakes the loop. With no wake, look on a timer:
            // lines come once in 5 minutes.
            let wait = if self.wake.is_some() {
                (60 - now().rem_euclid(60)) as u64 * 1000
            } else if self.hosts.iter().all(|h| h.last > 0 || h.gone.is_some()) { 5000 } else { 300 };
            let key = Input::getchr_ms(wait);
            if key.as_deref() == Some("WAKE") {
                if let Some(w) = self.wake.as_mut() { w.drain(); }
            }
            let mut dirty = false;
            while let Ok(m) = self.rx.try_recv() {
                self.take(m);
                dirty = true;
            }
            match key.as_deref() {
                Some("q") | Some("ESC") => break,
                Some("j") | Some("DOWN") => self.move_sel(1),
                Some("k") | Some("UP") => self.move_sel(-1),
                Some("PgDOWN") => self.move_sel(self.list.h as isize),
                Some("PgUP") => self.move_sel(-(self.list.h as isize)),
                Some("HOME") => self.move_sel(isize::MIN / 2),
                Some("END") => self.move_sel(isize::MAX / 2),
                Some("ENTER") | Some(" ") => self.toggle(),
                Some("h") | Some("LEFT") => self.left(),
                Some("l") | Some("RIGHT") => self.set_open(true),
                Some("t") => self.days = if self.days == 1 { 7 } else { 1 },
                Some("RESIZE") => self.layout(),
                Some("WAKE") if dirty => {}
                Some(_) => continue,
                None if !dirty && now() / 60 == minute => continue,
                None => {}
            }
            minute = now() / 60;
            self.render();
        }
        for slot in &self.children {
            if let Some(mut c) = slot.lock().unwrap().take() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }
}

/// The column, in characters, of byte `b` in the first line of `text`.
fn l_chars(text: &str, b: usize) -> usize {
    let first = text.lines().next().unwrap_or("");
    crust::strip_ansi(&first[..b]).chars().count() + 1
}

/// The servers in ~/.lookoutrc: "host <name> <ssh target>" lines. The
/// target is the last word, so a name may have spaces, as a heading has.
fn servers(text: &str) -> Vec<(String, String)> {
    text.lines()
        .filter_map(|l| {
            let f: Vec<&str> = l.split_whitespace().collect();
            (f.len() >= 3 && f[0] == "host").then(|| (f[1..f.len() - 1].join(" "), f[f.len() - 1].to_string()))
        })
        .collect()
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "-h" || a == "--help") {
        println!("{HELP}");
        return;
    }
    if args.iter().any(|a| a == "-v" || a == "--version") {
        println!("lookout {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    let rc = std::env::var("HOME").unwrap_or_default() + "/.lookoutrc";
    let list = servers(&std::fs::read_to_string(&rc).unwrap_or_default());
    if list.is_empty() {
        eprintln!("lookout: no servers in {rc}\n\n{HELP}");
        std::process::exit(2);
    }
    Crust::init();
    Crust::set_app_identity("lookout");
    App::new(list).run();
    Crust::cleanup();
    Crust::clear_screen();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_reads_without_ssh() {
        assert_eq!(reader("local", "true").get_program(), "sh");
        assert_eq!(reader("me@203.0.113.5", "true").get_program(), "ssh");
    }

    #[test]
    fn follow_prefers_gnu_tail_and_sleeps_where_there_is_no_log() {
        let d = std::env::temp_dir().join(format!("lookout-test-{}", std::process::id()));
        std::fs::create_dir_all(d.join("bin")).unwrap();
        std::fs::write(d.join(".checkup"), "").unwrap();
        use std::os::unix::fs::PermissionsExt;
        for stub in ["gnutail", "sleep"] {
            let f = d.join("bin").join(stub);
            std::fs::write(&f, format!("#!/bin/sh\necho {stub}\n")).unwrap();
            std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let run = || {
            let out = Command::new("sh")
                .args(["-c", &follow_cmd()])
                .current_dir(&d)
                .env("PATH", format!("{}:/usr/bin:/bin", d.join("bin").display()))
                .output()
                .unwrap();
            String::from_utf8_lossy(&out.stdout).into_owned()
        };
        let without = run();
        std::fs::write(d.join(".checkup.log"), "").unwrap();
        let with = run();
        std::fs::remove_dir_all(&d).unwrap();
        assert!(without.ends_with("sleep\n"));
        assert!(without.contains("@@ Facts\ncpus "));
        assert!(with.ends_with("gnutail\n"));
    }

    #[test]
    fn a_log_line_gives_each_check_its_number_and_trouble() {
        let (t, c) = parse_run("1700000000\tdisk=41=\tweb==timed out\tod=x=bad = line").unwrap();
        assert_eq!(t, 1700000000);
        assert_eq!(c[0], ("disk".into(), Some(41.0), String::new()));
        assert_eq!(c[1], ("web".into(), None, "timed out".into()));
        assert_eq!(c[2], ("od".into(), None, "bad = line".into()));
        assert!(parse_run("garbage").is_none());
    }

    #[test]
    fn the_list_keeps_checks_and_headings_and_skips_comments() {
        let items = parse_list("# a comment\n## Web\nurl site https://x/ ok\nnonsense here too\nproc chat weechat\n");
        assert_eq!(
            items,
            vec![
                Item::Head("Web".into()),
                Item::Check("url".into(), "site".into()),
                Item::Check("proc".into(), "chat".into()),
            ]
        );
    }

    #[test]
    fn services_follow_the_checks_and_empty_lists_are_left_out() {
        let items = parse_list(
            "## Web\nurl site https://x/ ok\n\n@@ Own\nshop.service\nowl@.service\n\
             @@ Services\nnginx.service loaded active running A web server\n\
             ● mail.service loaded failed failed Mail\nshop.service loaded active running Shop\n\
             @@ User services\nowl@a.service loaded active running Owl a\n\
             @@ Containers\ndb - - exited postgres, Exited (0)\n",
        );
        assert_eq!(
            items,
            vec![
                Item::Head("Web".into()),
                Item::Check("url".into(), "site".into()),
                Item::List("Apps".into()),
                Item::Unit("owl@a".into(), "running".into(), "Owl a".into()),
                Item::Unit("shop".into(), "running".into(), "Shop".into()),
                Item::List("Services".into()),
                Item::Unit("nginx".into(), "running".into(), "A web server".into()),
                Item::Unit("mail".into(), "failed".into(), "Mail".into()),
                Item::List("Containers".into()),
                Item::Unit("db".into(), "exited".into(), "postgres, Exited (0)".into()),
            ]
        );
        assert_eq!(unit_state("running"), State::Fine);
        assert_eq!(unit_state("failed"), State::Failing);
        assert_eq!(unit_state("exited"), State::Unknown);
    }

    #[test]
    fn all_starts_folded_on_row_one_and_folding_keeps_the_chosen_row() {
        let mut app = App::new(Vec::new());
        let items = parse_list("## A\nproc a x\n## B\nproc b y\n");
        app.hosts.push(Host { name: "web".into(), items, last: 0, gone: None });
        app.rebuild_rows();
        assert_eq!((app.sel, app.rows.len()), (0, 3));
        let at = |app: &App, title: &str| {
            app.rows.iter().position(|r| matches!(r, Row::Place(pi) if app.places[*pi].title == title)).unwrap()
        };
        for g in ["A", "B"] {
            app.sel = at(&app, g);
            app.set_open(true);
        }
        // Folding the last open checks once sent the choice to the top.
        for g in ["A", "B"] {
            app.sel = at(&app, g);
            app.set_open(false);
            assert_eq!(app.sel, at(&app, g));
        }
        app.sel = at(&app, "A");
        app.set_open(true);
        app.move_sel(1);
        assert!(matches!(app.rows[app.sel], Row::Check(..)));
        app.left();
        assert_eq!(app.sel, at(&app, "A"));
        assert!(!app.is_open(&app.rows[app.sel].clone()));
        app.move_sel(isize::MAX / 2);
        assert_eq!(app.sel, app.rows.len() - 1);
        app.move_sel(isize::MIN / 2);
        assert_eq!(app.sel, 0);
    }

    #[test]
    fn a_heading_and_a_host_of_the_same_name_are_one_server() {
        let mut app = App::new(Vec::new());
        let checks = parse_list("## ⌂ Web\nproc a x\n## ♜ Game\nurl spare https://x/ ok\ncert spare-tls x 14\n## ✿ Shop\nurl s https://y/ ok\n");
        app.hosts.push(Host { name: "web".into(), items: checks, last: 0, gone: None });
        let units = parse_list("@@ Own\nspare.service\n@@ Services\nspare.service loaded active running spare\n");
        app.hosts.push(Host { name: "game".into(), items: units, last: 0, gone: None });
        app.rebuild_rows();
        let titles: Vec<&str> = app.places.iter().map(|p| p.title.as_str()).collect();
        assert_eq!(titles, ["⌂ Web", "♜ Game", "✿ Shop"]);
        let game = &app.places[1];
        assert_eq!((game.host, game.checks.len(), game.lists.len()), (Some(1), 2, 1));
        assert_eq!(app.places[2].host, None);
        let check = |k: &str, n: &str| Row::Check(0, k.into(), n.into());
        assert!(app.is_app(&check("url", "spare"), "spare") && app.is_app(&check("cert", "spare-tls"), "spare-tls"));
        assert!(!app.is_app(&check("proc", "a"), "a"));
    }

    #[test]
    fn each_service_gets_the_colour_of_its_kind() {
        assert_eq!(kind_of(APPS, "spare").0, "app");
        assert_eq!(kind_of("Containers", "db").0, "container");
        assert_eq!(kind_of("Services", "apache2").0, "web server");
        assert_eq!(kind_of("Services", "postgresql@16-main").0, "database");
        assert_eq!(kind_of("Services", "systemd-networkd").0, "network");
        assert_eq!(kind_of("Services", "systemd-udevd").0, "hardware");
        assert_eq!(kind_of("Services", "systemd-journald").0, "system");
        assert_eq!(kind_of("Services", "ModemManager").0, "network");
        assert_eq!(kind_of("Services", "bitlbee"), ("service", 252));
    }

    #[test]
    fn the_strip_turns_red_where_a_run_failed() {
        let run = |t, why: &str| Run { t, value: None, why: why.into() };
        let runs = [run(1, ""), run(2, "down"), run(3, ""), run(4, "")];
        let refs: Vec<&Run> = runs.iter().collect();
        let s = crust::strip_ansi(&strip(&refs, 2));
        assert_eq!(s.chars().count(), 2);
        assert!(strip(&refs, 2).starts_with(&style::fg("█", FAIL)));
        assert!(strip(&refs[2..], 8).contains(&style::fg("█", OK)));
    }

    #[test]
    fn a_long_series_is_averaged_down_to_the_dots_across() {
        assert_eq!(squeeze(&[1.0, 3.0, 5.0, 7.0], 2), vec![2.0, 6.0]);
        assert_eq!(squeeze(&[1.0, 2.0], 10), vec![1.0, 2.0]);
    }

    #[test]
    fn a_check_is_amber_for_a_day_after_it_failed() {
        let run = |t, why: &str| Run { t, value: None, why: why.into() };
        let q = |runs: Vec<Run>| runs.into_iter().collect::<VecDeque<Run>>();
        assert_eq!(check_state(None), State::Unknown);
        assert_eq!(check_state(Some(&q(vec![run(1, ""), run(2, "down")]))), State::Failing);
        assert_eq!(check_state(Some(&q(vec![run(1, "down"), run(2, "")]))), State::Shaky);
        assert_eq!(check_state(Some(&q(vec![run(1, "down"), run(90000, "")]))), State::Fine);
    }

    #[test]
    fn a_server_is_red_when_all_fail_and_amber_when_some_do() {
        use State::*;
        assert_eq!(group_state(&[Fine, Shaky]), (OK, String::new()));
        assert_eq!(group_state(&[Fine, Failing, Failing]), (WARN, "2 down".into()));
        assert_eq!(group_state(&[Failing, Unknown]), (FAIL, "down".into()));
        assert_eq!(group_state(&[Unknown]), (DIM, String::new()));
    }

    #[test]
    fn the_facts_read_as_a_short_line() {
        let items = parse_list(
            "@@ Facts\ncpus 4\nram 2018724\ndisk 25624980 74%\nos Ubuntu 20.04.6 LTS\n\
             kernel 5.4.0-241-generic\nup 100.5\nnet -1 12391293452 17484269206\n\
             @@ Services\nnginx.service loaded active running Web\n",
        );
        assert!(matches!(&items[0], Item::Fact(k, v) if k == "cpus" && v == "4"));
        assert!(matches!(items.last(), Some(Item::Unit(..))));
        assert_eq!(
            facts_of(&items),
            [
                "4 CPUs",
                "1.9 GB RAM",
                "24 GB disk, 74% used",
                "Ubuntu 20.04.6 LTS",
                "up 2 min",
                "12 GB in, 16 GB out since boot",
                "kernel 5.4.0-241",
            ]
        );
        let one = parse_list("@@ Facts\ncpus 1\nnet 1000 536870912 0\nos \n");
        assert_eq!(facts_of(&one), ["1 CPU", "1 Gbit/s link, 512 MB in, 0 B out since boot"]);
    }

    #[test]
    fn rc_lines_name_the_servers() {
        assert_eq!(servers("# x\nhost web me@1.2.3.4\nhost bad\n"), vec![("web".into(), "me@1.2.3.4".into())]);
        assert_eq!(servers("host Passion Fruits pf\n"), vec![("Passion Fruits".into(), "pf".into())]);
    }

    #[test]
    fn times_read_as_how_long_ago() {
        assert_eq!(ago(30), "just now");
        assert_eq!(ago(300), "5 min ago");
        assert_eq!(ago(7200), "2 h ago");
        assert_eq!(ago(3 * 86400), "3 d ago");
    }
}
