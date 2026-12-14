import socket
import time

HOST = "127.0.0.1"
PORT = 5051
SPLIT_UPDATE = False

with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
    listener.bind((HOST, PORT))
    listener.listen(1)
    print(f"Listening on {HOST}:{PORT}", flush=True)

    connection, address = listener.accept()
    with connection:
        print(f"Client connected from {address[0]}:{address[1]}")
        connection.sendall(b"DEMO,100.25\n")
        time.sleep(0.25)

        if SPLIT_UPDATE:
            connection.sendall(b"DEMO,")
            time.sleep(0.5)
            connection.sendall(b"100.50\n")
        else:
            connection.sendall(b"DEMO,100.50\n")
