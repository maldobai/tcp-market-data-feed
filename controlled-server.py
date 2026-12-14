"""Controlled localhost sender for the reconnect check. Run with fault or fresh."""
import argparse
import os
import socket
import time
from datetime import datetime, timezone

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("mode", choices=["fault", "fresh"])
mode = parser.parse_args().mode


def log(message):
    print(datetime.now(timezone.utc).isoformat(timespec="microseconds"),
          f"mono_ns={time.monotonic_ns()}", f"pid={os.getpid()}", message, flush=True)


with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 5051))
    listener.listen(1)
    log(f"LISTENING {mode}")
    connection, peer = listener.accept()
    with connection:
        log(f"ACCEPTED peer={peer}")
        if mode == "fault":
            connection.sendall(b"DEMO,100.25\n")
            time.sleep(0.25)
            connection.sendall(b"DEMO,")
            log("Sent unfinished record. Stop only this server now.")
        else:
            time.sleep(0.25)
            connection.sendall(b"DEMO,")
            log("Sent replacement prefix")
            time.sleep(0.5)
            connection.sendall(b"100.75\n")
            log("Sent complete replacement")
        connection.recv(1)  # Keep the stream open until either process is stopped.
