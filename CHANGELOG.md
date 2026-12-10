# Changelog

## 0.3.1 (2026-12-10)

- A server's name in `~/.lookoutrc` may have spaces, so a host can be
  named like a `## ` heading with two words (`host Passion Fruits pf`)
  and its facts and services join that heading's checks.

## 0.3.0 (2026-12-10)

- The top line shows the chosen server's facts: CPUs, memory, disk
  size and use, system, time since boot, traffic in and out since boot,
  and the kernel. They are read once per connection, mostly from /proc
  and /sys. On a narrow screen the last facts drop off first.
- The other servers left the top line, since the tree shows each in the
  same colour.

## 0.2.9 (2026-11-28)

- Any check named after an app is gold, not only a process check: a
  web page or certificate check counts too, and a name that ends in
  `-tls` counts for the app before it. The check matches the apps of
  the server it is listed under, even when another server runs it.

## 0.2.8 (2026-11-28)

- A process check that watches one of your apps has its name in the
  app's bold gold too, so the same program has the same colour in both
  places.

## 0.2.7 (2026-11-28)

- Each service's name has the colour of its kind: your apps in bold
  gold, containers in light blue, and the rest by a word in the name
  (web server, database, network, access, hardware, sound and desktop,
  packages, system). The right pane names the kind.

## 0.2.6 (2026-11-28)

- lookout starts with every branch folded and the first row chosen.

## 0.2.5 (2026-11-28)

- The services you made yourself come first under each server, in an
  open branch called Apps. lookout knows them by their unit files in
  `/etc/systemd/system` or `~/.config/systemd/user` (files only, so
  masks and aliases are left out, and snap's own files too). A template
  file such as `name@.service` covers each `name@x`.

## 0.2.4 (2026-11-28)

- The tree starts from the servers, not from the hosts that run the
  checks. A server watched over the web (a `## ` heading) no longer
  sits under the host that checks it. A heading and a host with the
  same name are one server, with its checks and its services together.

## 0.2.3 (2026-11-28)

- A server with no checks, only services, works: the top line no longer
  says "connecting" for it, and its connection sleeps instead of
  running `tail -F` on a missing log (GNU tail looks for it each second).

## 0.2.2 (2026-11-28)

- The keys and the version moved from the top line to a bar at the
  bottom, as in the other Fe2O3 apps.

## 0.2.1 (2026-11-28)

- PgUp, PgDn, Home and End move in the list.
- Left on a check or a service folds the branch above it and chooses it.
- Fixed: folding the last open checks sent the choice to the top row.

## 0.2.0 (2026-11-28)

- Lists each server's services: the systemd ones that run or have
  failed, the user's own, and Docker containers while Docker runs. They
  come once per connection, on the same ssh connection as the checks.
- The list on the left is a tree of hosts, servers, checks and
  services. Enter or Space folds and opens a branch; h and l do too.
  The services start folded.
- Fixed: the README said lookout wakes every 5 seconds; it wakes once a
  minute and when a server sends a line.

## 0.1.5 (2026-11-18)

- The version at the bottom right, amber once lookout is rebuilt

## 0.1.3 (2026-11-03)

- Follows each log with GNU tail (`gnutail`) where it exists. Ubuntu's
  own `tail` (uutils) woke about once a second while lookout was open;
  GNU tail sleeps until the log changes.

## 0.1.2 (2026-11-03)

- The target `local` in `~/.lookoutrc` reads this machine's own checks,
  without ssh.
- A release workflow builds binaries for Linux and macOS.

## 0.1.1 (2026-11-03)

- Colours: a server is green, amber when some checks fail, red when all
  fail or its host does not answer. A check is amber for a day after it
  failed.
- A `## ` line in `~/.checkup` starts a server; the top line shows them all.

## 0.1.0 (2026-11-03)

- First version: the checks of fleet's checkup.py as a list, a graph per
  check over 24 hours or 7 days, and a strip of failed runs.
