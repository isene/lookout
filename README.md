# lookout

<img src="img/lookout.svg" align="right" width="150">

**Your servers at a glance: every check as a status and a graph. Written in Rust.**

![Version](https://img.shields.io/badge/version-0.2.9-blue) ![Rust](https://img.shields.io/badge/language-Rust-f74c00) ![License](https://img.shields.io/badge/license-Unlicense-green) ![Platform](https://img.shields.io/badge/platform-Linux%20%7C%20macOS-blue) ![Stay Amazing](https://img.shields.io/badge/Stay-Amazing-important)

Server checks as statuses and graphs, in the terminal. Part of the
[Fe2O3](https://github.com/isene/fe2o3) suite, built on
[crust](https://github.com/isene/crust) and
[plot](https://github.com/isene/plot).

The checks come from `server/checkup.py` in
[fleet](https://github.com/isene/fleet), which each server runs from cron
every 5 minutes. lookout shows them:

- each server in green (all checks work), amber (some fail) or red
  (all fail, or no connection);
- each check in green, amber (it failed in the last 24 hours) or red,
  with its latest number (a page's answer time, the disk's use, a
  certificate's days left);
- the chosen server's facts in the top line: CPUs, memory, disk size
  and use, system, time since boot, traffic in and out since boot, and
  the kernel (and the link speed, where the network card tells it);
- a graph of the chosen check over 24 hours or 7 days;
- a strip under the graph, red where a run failed;
- the services that run or have failed on each server (systemd, and
  Docker containers while Docker runs);
- the services you made yourself first, in a branch called Apps.
  lookout knows them by their unit files, made by hand in
  `/etc/systemd/system` or `~/.config/systemd/user`;
- each service's name in the colour of its kind: your apps in bold
  gold, then web servers, databases, network, access, hardware, sound
  and desktop, packages, system and containers. The right pane names
  the kind. A check named after an app of its server, or after it with
  `-tls`, is gold too. The dot keeps green, amber or red for the state.

The list on the left is a tree: each server, its checks and its
services. It starts with every branch folded and the first server
chosen.

## Setup

`~/.lookoutrc` names the servers, one per line:

```
host  web     me@203.0.113.5
host  laptop  local
```

The target `local` reads this machine's own checks, without ssh. A
server with no `~/.checkup` shows only its services. A name may have
spaces (`host  Passion Fruits  pf`), since the target is the last word.

lookout opens one ssh connection per server while it runs. It reads the
server's `~/.checkup` and its list of services once, and follows its
`~/.checkup.log`.

In `~/.checkup` a line starting with `## ` starts a server, so one host
can watch others over the web. A server with the name of a host in
`~/.lookoutrc` is that host: its checks and services sit in one branch.
A symbol in front shows its kind:

```
## ⌂ Home
proc   chat   weechat
## ♜ Game
url    site   https://example.org/ Welcome
```

## Keys

| Key | Does |
|-----|------|
| `j` `k` or `Up` `Down` | choose a row |
| `PgUp` `PgDn` `Home` `End` | a page up or down, the first or last row |
| `Enter` or `Space` | fold or open a branch |
| `Left` or `h` | fold the branch, or the one above a check |
| `Right` or `l` | open the branch |
| `t` | 24 hours or 7 days |
| `q` | quit |

## Cost

Open, lookout wakes once a minute and when a server sends a line, and
ssh sends one keep-alive a minute. The services and the facts are read
once per connection, so a service that fails later shows after the next
reconnect. The time since boot keeps counting; the traffic and the disk
use stay as they were at the connection. Closed, nothing runs.

## Build

```bash
PATH="/usr/bin:$PATH" cargo build --release
```

Public domain ([Unlicense](LICENSE)).
