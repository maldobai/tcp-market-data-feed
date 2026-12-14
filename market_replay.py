"""Eight simulated market ticks and a real, controlled TCP sender restart on localhost."""
import multiprocessing as mp
import signal
import socket
import time

from client import HOST, PORT, log_event

PRICES = ("100.15", "100.20", "100.25", "100.30", "100.40", "100.60", "100.75", "100.65")
TICK_SECONDS = 1.5
FAULT_TICK = 4
RESTART_TICK = 7


def event(message):
    log_event(message, time.monotonic_ns())


def serve(current_tick, changed, initial, first_sent, prefix_sent):
    signal.signal(signal.SIGINT, signal.SIG_IGN)  # The market controller handles Control-C.
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((HOST, PORT))
        listener.listen(1)
        event(f"FEED LISTENING {HOST}:{PORT}")
        conn, peer = listener.accept()
        with conn:
            event(f"FEED ACCEPTED peer={peer}")
            last_sent = 0
            while last_sent < len(PRICES):
                with changed:
                    changed.wait_for(lambda: current_tick.value > last_sent)
                    tick = current_tick.value
                price = PRICES[tick - 1]
                if initial and tick == FAULT_TICK:
                    conn.sendall(b"DEMO,")
                    event(f"FEED PARTIAL tick={tick} bytes=5")
                    prefix_sent.set()
                    conn.recv(1)  # The controller stops this process before it sends the price.
                    return
                if not initial and last_sent == 0:
                    # Snapshot the latest tick at accept; do not replay ticks missed during downtime.
                    conn.sendall(b"DEMO,")
                    event(f"FEED SNAPSHOT tick={tick} price={price} sending_prefix")
                    time.sleep(0.5)
                    conn.sendall(f"{price}\n".encode("ascii"))
                else:
                    conn.sendall(f"DEMO,{price}\n".encode("ascii"))
                event(f"FEED COMPLETE tick={tick} price={price}")
                if initial and last_sent == 0:
                    first_sent.set()
                last_sent = tick
            conn.recv(1)  # Keep the last price live until the demo is stopped.


def wait_for_sender(ready, sender):
    while not ready.wait(0.2):
        if not sender.is_alive():
            raise RuntimeError(f"Feed sender exited early (exit code {sender.exitcode})")


def main():
    ctx = mp.get_context("spawn")
    current_tick = ctx.RawValue("i", 1)
    changed = ctx.Condition()
    first_sent, prefix_sent = ctx.Event(), ctx.Event()

    def start_sender(initial):
        p = ctx.Process(target=serve, args=(current_tick, changed, initial, first_sent, prefix_sent))
        p.start()
        return p

    event(f"MARKET tick=1 price={PRICES[0]}")
    sender = start_sender(initial=True)
    try:
        wait_for_sender(first_sent, sender)  # The price stays at tick 1 until the client is ready.
        origin = time.monotonic()
        for tick, price in enumerate(PRICES[1:], start=2):
            time.sleep(max(0.0, origin + (tick - 1) * TICK_SECONDS - time.monotonic()))
            with changed:
                current_tick.value = tick
                event(f"MARKET tick={tick} price={price}")
                changed.notify_all()
            if tick == FAULT_TICK:
                wait_for_sender(prefix_sent, sender)
                sender.terminate()
                sender.join()
                event(f"FEED OFFLINE stopped_pid={sender.pid}")
            elif tick == RESTART_TICK:
                sender = start_sender(initial=False)
                event(f"FEED RESTART new_pid={sender.pid}")
        event("MARKET END. Stop the client with Control-C when you finish reading the output.")
        sender.join()
    finally:
        if sender.is_alive():
            sender.terminate()
        sender.join()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
