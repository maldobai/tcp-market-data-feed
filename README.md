# TCP Market Data Feed

A Python simulation of a local quote feed. The client treats TCP as a byte stream, buffers partial messages, and only updates the displayed quote after a complete newline-terminated record arrives. If the connection drops, it marks the previous quote stale, discards the partial record, and retries. The first valid quote on the new connection restores live status.

## Run the replay

Python 3.10+; no third-party packages. All traffic stays on localhost (port 5051). Prices are synthetic.

Run these in separate terminals:

```sh
python3 market_replay.py
python3 client.py
```

The replay stops the first sender mid-record, then starts a replacement sender. Watch for `STALE`, a reconnect with an empty buffer, and a new `LIVE` quote. Press Ctrl+C in both terminals when done.

For a simpler test, run `python3 server.py` with the same client. Set `SPLIT_UPDATE = True` in that sender to split the second quote across two writes. The separate `controlled-server.py` script supports a manual restart: run it with `fault`, stop it when it reports the unfinished record, then rerun it with `fresh` while leaving the client running.
