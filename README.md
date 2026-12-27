# machined-shim

Make `machinectl shell` work for SysVinit environments.

## Overview

`machinectl shell` relies on the container's system D-Bus exposing `org.freedesktop.systemd1.Manager.StartTransientUnit`.
`machined-shim` implements this minimal D-Bus interface on SysVinit containers (where `dbus` is running, without systemd).

## Requirements

- Linux kernel >= 5.3 (`pidfd_open`)
- Python >= 3.10
- `jeepney` (`python3-jeepney`)
- System `dbus` daemon running inside the container

## Installation

```sh
install -m 0755 machined-shim.py /usr/local/bin/machined-shim
install -m 0644 etc/dbus-1/system.d/org.freedesktop.systemd1.conf /etc/dbus-1/system.d/
install -m 0755 init.d/machined-shim /etc/init.d/

service dbus reload
update-rc.d machined-shim defaults
service machined-shim start
```
