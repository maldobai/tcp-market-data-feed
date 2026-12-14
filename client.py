import os
import re
import socket
import time
from datetime import datetime, timezone

HOST = "127.0.0.1"
PORT = 5051
RETRY_SECONDS = 1
QUOTE = re.compile(rb"DEMO,[0-9]+(?:\.[0-9]+)?")


def log_event(message, at_ns):
    utc = datetime.now(timezone.utc).isoformat(timespec="microseconds")
    print(f"{utc} mono_ns={at_ns} pid={os.getpid()} {message}", flush=True)


def main():
    latest_quote = None
    stale_since = None

    while True:
        try:
            connection = socket.create_connection((HOST, PORT), timeout=5)
        except OSError as error:
            log_event(f"Connect failed: {error}. Retrying in {RETRY_SECONDS}s.", time.monotonic_ns())
            time.sleep(RETRY_SECONDS)
            continue

        with connection:
            # The connect timeout applies only to dialing. A quiet feed may still be connected.
            connection.settimeout(None)
            received = bytearray()
            status = "STALE" if stale_since is not None else "WAITING"
            log_event(f"CONNECTED status={status} buffer_bytes={len(received)}", time.monotonic_ns())

            while True:
                try:
                    chunk = connection.recv(1024)
                except OSError as error:
                    disconnected_at = time.monotonic_ns()
                    reason = str(error)
                    break

                read_at = time.monotonic_ns()
                if not chunk:
                    disconnected_at = read_at
                    reason = "EOF"
                    break

                if not received:
                    frame_started_at = read_at
                print(f"Read chunk: {chunk!r}", flush=True)
                received.extend(chunk)

                while b"\n" in received:
                    frame, _, received = received.partition(b"\n")
                    framing_ms = (read_at - frame_started_at) / 1_000_000
                    frame_started_at = read_at
                    if not QUOTE.fullmatch(frame):
                        print(f"Ignored invalid record: {frame!r}", flush=True)
                        continue

                    quote = frame.decode("ascii")
                    accepted_at = time.monotonic_ns()
                    if stale_since is not None:
                        recovery_ms = (accepted_at - stale_since) / 1_000_000
                        log_event(f"LIVE {quote} recovery_ms={recovery_ms:.2f}", accepted_at)
                        stale_since = None
                    else:
                        if latest_quote is not None:
                            print(f"Previous quote {latest_quote} held for {framing_ms:.2f} ms during update")
                        log_event(f"LIVE {quote}", accepted_at)
                    latest_quote = quote
                    print(f"Received quote: {quote}", flush=True)

            detail = f"reason={reason} discarded_bytes={len(received)}"
            if latest_quote is not None and stale_since is None:
                stale_since = disconnected_at
                log_event(f"STALE {latest_quote} {detail}", disconnected_at)
            else:
                log_event(f"DISCONNECTED status={status} {detail}", disconnected_at)
            received.clear()
        time.sleep(RETRY_SECONDS)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
