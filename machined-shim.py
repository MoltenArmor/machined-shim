#!/usr/bin/python3
# /// script
# requires-python = '>=3.10'
# dependencies = [
#   'jeepney'
# ]
# ///
# pyright: standard
# Author: Kwok "Molten Armor" Guy

import fcntl
import logging
import os
import pwd
import selectors
import signal
import subprocess
import sys
import termios
from collections import deque
from collections.abc import Mapping
from contextlib import ExitStack
from itertools import count
from pathlib import Path
from typing import Any, TypeAlias

from jeepney import (
    DBusAddress,
    FileDescriptor,
    HeaderFields,
    MatchRule,
    Message,
    MessageType,
    message_bus,
    new_error,
    new_method_return,
    new_signal,
)
from jeepney.io.blocking import DBusConnection, Proxy, open_dbus_connection

Variant: TypeAlias = Any  # pyright: ignore[reportExplicitAny]

LOCALE_FILE = Path("/etc/default/locale")
DEFAULT_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

SERVICE = "org.freedesktop.systemd1"
INTERFACE = "org.freedesktop.systemd1.Manager"
PATH = "/org/freedesktop/systemd1"
MANAGER_ADDRESS = DBusAddress(PATH, bus_name=SERVICE, interface=INTERFACE)

logging.basicConfig(level=logging.INFO)


def load_locale_env() -> Mapping[str, str]:
    try:
        text = LOCALE_FILE.read_text(encoding="utf-8")
    except FileNotFoundError:
        return {"LANG": "POSIX"}

    return {
        k.strip(): v.strip().strip("\"'")
        for k, v in (
            line.removeprefix("export ").split("=", 1)
            for line in map(str.strip, text.splitlines())
            if line and not line.startswith("#") and "=" in line
        )
    }


def resolve_workdir(workdir: str | None, home: Path) -> Path | None:
    if not workdir:
        return None

    ignore_missing, raw = workdir.startswith("-"), workdir.removeprefix("-")

    if raw == "~":
        resolved = home
    elif raw.startswith("~/"):
        resolved = home / raw.removeprefix("~/")
    else:
        resolved = Path(raw)

    if resolved.is_dir():
        return resolved

    if ignore_missing:
        return None

    raise FileNotFoundError(f"{resolved} is not a valid directory!")


def set_ctty() -> None:
    if os.isatty(0):
        fcntl.ioctl(0, termios.TIOCSCTTY, 0)


def spawn_transient_unit(properties: Mapping[str, Variant]) -> subprocess.Popen[bytes]:
    # See https://www.freedesktop.org/software/systemd/man/latest/org.freedesktop.systemd1.html
    # D-Bus variants decode as (signature, value)
    stdin, stdout, stderr = (
        v[1] if (v := properties.get(key)) else None
        for key in (
            "StandardInputFileDescriptor",
            "StandardOutputFileDescriptor",
            "StandardErrorFileDescriptor",
        )
    )

    tmp, argv, _ = properties["ExecStart"][1][0]
    exec = Path(tmp)
    del tmp

    if not exec.is_file():
        raise FileNotFoundError(f"{exec} is not a file!")
    if not os.access(exec, os.X_OK):
        raise PermissionError(f"{exec} is not executable!")

    user, userdb = (
        (user := v[1] if (v := properties.get("User")) else None),
        pwd.getpwnam(user or "root"),
    )

    cwd = resolve_workdir(
        v[1] if (v := properties.get("WorkingDirectory")) else None,
        Path(userdb.pw_dir),
    )

    env = {
        "PATH": os.environ.get("PATH") or DEFAULT_PATH,
        "USER": userdb.pw_name,
        "LOGNAME": userdb.pw_name,
        "HOME": userdb.pw_dir,
        "SHELL": userdb.pw_shell,
        **load_locale_env(),
        **dict(
            entry.split("=", 1)
            for entry in (
                properties["Environment"][1] if properties.get("Environment") else ()
            )
            if "=" in entry
        ),
    }

    proc = subprocess.Popen(
        argv,
        executable=exec,
        stdin=stdin,
        stdout=stdout,
        stderr=stderr,
        cwd=cwd,
        env=env,
        close_fds=True,
        start_new_session=True,
        preexec_fn=set_ctty,  # noqa: PLW1509 - single-threaded daemon
        user=userdb.pw_uid if user else None,
        group=userdb.pw_gid if user else None,
        extra_groups=os.getgrouplist(userdb.pw_name, userdb.pw_gid) if user else None,
    )

    logging.info(f"Spawned child: pid={proc.pid}")
    return proc


def close_message_fds(properties: Mapping[str, Variant], stack: ExitStack) -> None:
    for _, value in properties.values():
        if isinstance(value, FileDescriptor):
            stack.enter_context(value)


def assert_root_caller(bus_proxy: Proxy, msg: Message) -> None:
    if not (sender := msg.header.fields.get(HeaderFields.sender)):
        raise PermissionError("Missing D-Bus sender")

    (uid,) = bus_proxy.GetConnectionUnixUser(sender)
    if uid != 0:
        raise PermissionError(f"Caller UID {uid} is not permitted")


def drain_bus_messages(conn: DBusConnection) -> None:
    while True:
        try:
            conn.recv_messages(timeout=0)
        except TimeoutError:
            break


def main() -> None:
    wake_r, wake_w = os.pipe()
    for fd in (wake_r, wake_w):
        os.set_blocking(fd, False)
    prev_wakeup_fd = signal.set_wakeup_fd(wake_w, warn_on_full_buffer=False)
    signal.signal(signal.SIGTERM, lambda *_: None)
    signal.signal(signal.SIGINT, lambda *_: None)

    job_counter = count(1)
    pending: deque[Message] = deque()
    pidfds: set[int] = set()

    try:
        with (
            open_dbus_connection(bus="SYSTEM", enable_fds=True) as conn,
            conn.filter(
                MatchRule(type=MessageType.method_call, path=PATH, interface=INTERFACE),
                queue=pending,
            ),
            selectors.DefaultSelector() as sel,
        ):
            logging.info("Connected to system bus.")

            bus_proxy = Proxy(message_bus, conn)
            if bus_proxy.RequestName(SERVICE) != (1,):
                logging.error("Failed to request service! Exiting...")
                sys.exit(1)

            logging.info("Successfully requested service name.")

            sel.register(conn.sock, selectors.EVENT_READ, data="bus")
            sel.register(wake_r, selectors.EVENT_READ, data="shutdown")

            running = True
            while running:
                for key, _ in sel.select():
                    match key.data:
                        case "shutdown":
                            logging.info("Received shutdown signal, exiting...")
                            running = False
                            break

                        case "bus":
                            drain_bus_messages(conn)

                        case subprocess.Popen() as proc:
                            sel.unregister(key.fd)
                            os.close(key.fd)
                            pidfds.discard(key.fd)
                            logging.info(
                                f"Reaped child: pid={proc.pid}, returncode={proc.wait()}"
                            )

                while running and pending:
                    msg, member = (
                        (msg := pending.popleft()),
                        msg.header.fields.get(HeaderFields.member),
                    )

                    with ExitStack() as fd_stack:
                        properties = (
                            dict(msg.body[2])
                            if member == "StartTransientUnit" and len(msg.body) >= 3
                            else {}
                        )
                        close_message_fds(properties, fd_stack)

                        try:
                            assert_root_caller(bus_proxy, msg)

                            match member:
                                case "StartTransientUnit":
                                    unit_name = msg.body[0]
                                    logging.info(
                                        f"StartTransientUnit: unit={unit_name}, properties={properties}"
                                    )

                                    proc, pidfd = (
                                        (proc := spawn_transient_unit(properties)),
                                        os.pidfd_open(proc.pid),
                                    )
                                    pidfds.add(pidfd)
                                    sel.register(pidfd, selectors.EVENT_READ, data=proc)

                                    job_id, job_path = (
                                        (job_id := next(job_counter)),
                                        f"{PATH}/job/{job_id}",
                                    )
                                    conn.send(new_method_return(msg, "o", (job_path,)))
                                    conn.send(
                                        new_signal(
                                            MANAGER_ADDRESS,
                                            "JobRemoved",
                                            "uoss",
                                            (job_id, job_path, unit_name, "done"),
                                        )
                                    )

                                case "Subscribe" | "Unsubscribe":
                                    conn.send(new_method_return(msg))

                                case _:
                                    conn.send(
                                        new_error(
                                            msg,
                                            "org.freedesktop.DBus.Error.UnknownMethod",
                                            "s",
                                            (f"Unknown method: {member}",),
                                        )
                                    )

                        except PermissionError as e:
                            logging.warning(f"Permission denied: {e}")
                            conn.send(
                                new_error(
                                    msg,
                                    "org.freedesktop.DBus.Error.AccessDenied",
                                    "s",
                                    (str(e),),
                                )
                            )
                        except Exception as e:  # noqa: BLE001 - D-Bus handler boundary
                            logging.error(f"Error handling {member}: {e}")
                            conn.send(
                                new_error(
                                    msg,
                                    "org.freedesktop.DBus.Error.Failed",
                                    "s",
                                    (str(e),),
                                )
                            )

                    # Drain any messages buffered while awaiting GetConnectionUnixUser reply
                    drain_bus_messages(conn)
    finally:
        signal.set_wakeup_fd(prev_wakeup_fd)
        for fd in (*pidfds, wake_r, wake_w):
            os.close(fd)


if __name__ == "__main__":
    main()
