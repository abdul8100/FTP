import os
import socket
import sys
import threading
import signal


STORAGE_DIR = "server_storage"
running = True


def ensure_storage_dir():
    if not os.path.exists(STORAGE_DIR):
        os.makedirs(STORAGE_DIR)


def recv_line(sock, buffer):
    while b"\n" not in buffer:
        chunk = sock.recv(1024)

        if not chunk:
            return None, buffer

        buffer += chunk

    line, buffer = buffer.split(b"\n", 1)

    return line.decode("utf-8", errors="replace").strip(), buffer


def recv_exact(sock, num_bytes, buffer):
    data = bytearray()

    if buffer:
        take = min(len(buffer), num_bytes)
        data.extend(buffer[:take])
        buffer = buffer[take:]

    while len(data) < num_bytes:
        remaining = num_bytes - len(data)

        chunk = sock.recv(min(4096, remaining))

        if not chunk:
            raise ConnectionError(
                "Client disconnected before sending complete file."
            )

        data.extend(chunk)

    return bytes(data), buffer


def send_line(sock, message):
    sock.sendall((message + "\n").encode("utf-8"))


def handle_put(conn, parts, buffer, client_str):
    if len(parts) != 3:
        send_line(conn, "ERR Invalid PUT syntax")
        return buffer

    filename = os.path.basename(parts[1])

    try:
        filesize = int(parts[2])

        if filesize < 0:
            raise ValueError

    except ValueError:
        send_line(conn, "ERR Invalid file size")
        return buffer

    filepath = os.path.join(STORAGE_DIR, filename)

    print(
        f"[+] {client_str} uploading "
        f"{filename} ({filesize} bytes)"
    )

    try:
        data, buffer = recv_exact(
            conn,
            filesize,
            buffer
        )

        with open(filepath, "wb") as file:
            file.write(data)

        send_line(conn, f"OK {filesize}")

        print(
            f"[+] Saved {filename} "
            f"({filesize} bytes)"
        )

    except Exception as e:
        print(f"[-] PUT error: {e}")

        if os.path.exists(filepath):
            os.remove(filepath)

        try:
            send_line(conn, f"ERR {e}")
        except Exception:
            pass

    return buffer


def handle_get(conn, parts, client_str):
    if len(parts) != 2:
        send_line(conn, "ERR Invalid GET syntax")
        return

    filename = os.path.basename(parts[1])
    filepath = os.path.join(STORAGE_DIR, filename)

    if not os.path.isfile(filepath):
        send_line(conn, "ERR File not found")

        print(
            f"[-] {client_str} requested "
            f"missing file {filename}"
        )

        return

    filesize = os.path.getsize(filepath)

    send_line(conn, f"OK {filesize}")

    print(
        f"[+] Sending {filename} "
        f"({filesize} bytes) to {client_str}"
    )

    with open(filepath, "rb") as file:
        while True:
            data = file.read(4096)

            if not data:
                break

            conn.sendall(data)

    print(
        f"[+] Finished sending {filename}"
    )


def handle_list(conn, client_str):
    files = []

    for filename in os.listdir(STORAGE_DIR):

        filepath = os.path.join(
            STORAGE_DIR,
            filename
        )

        if os.path.isfile(filepath):
            filesize = os.path.getsize(filepath)
            files.append((filename, filesize))

    send_line(conn, f"OK {len(files)}")

    for filename, filesize in files:
        send_line(
            conn,
            f"{filename} {filesize}"
        )

    print(
        f"[+] Sent LIST ({len(files)} files) "
        f"to {client_str}"
    )


def handle_client(conn, addr):
    client_str = f"{addr[0]}:{addr[1]}"

    print(
        f"[+] Client connected from {client_str}"
    )

    buffer = b""

    try:
        while True:

            command_line, buffer = recv_line(
                conn,
                buffer
            )

            if command_line is None:
                break

            if not command_line:
                continue

            print(
                f"[>] {client_str}: "
                f"{command_line}"
            )

            parts = command_line.split()

            if not parts:
                continue

            command = parts[0].upper()

            if command == "PUT":

                buffer = handle_put(
                    conn,
                    parts,
                    buffer,
                    client_str
                )

            elif command == "GET":

                handle_get(
                    conn,
                    parts,
                    client_str
                )

            elif command == "LIST":

                handle_list(
                    conn,
                    client_str
                )

            elif command == "QUIT":

                print(
                    f"[-] {client_str} requested disconnect"
                )

                break

            else:

                send_line(
                    conn,
                    "ERR Unknown command"
                )

    except (ConnectionResetError, ConnectionError, OSError) as e:

        print(
            f"[-] {client_str} disconnected: {e}"
        )

    finally:

        try:
            conn.close()
        except Exception:
            pass

        print(
            f"[-] Connection closed: {client_str}"
        )


def shutdown_server(signum, frame):
    global running

    running = False

    print("\n[*] Shutting down server...")


def main():
    global running

    if len(sys.argv) != 2:
        print("Usage: python3 FTPServer.py <port>")
        sys.exit(1)

    try:
        port = int(sys.argv[1])
    except ValueError:
        print("[-] Invalid port number.")
        sys.exit(1)

    if port < 1 or port > 65535:
        print("[-] Port must be between 1 and 65535.")
        sys.exit(1)

    ensure_storage_dir()

    signal.signal(
        signal.SIGINT,
        shutdown_server
    )

    server_sock = socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM
    )

    server_sock.setsockopt(
        socket.SOL_SOCKET,
        socket.SO_REUSEADDR,
        1
    )

    server_sock.bind(
        ("0.0.0.0", port)
    )

    server_sock.listen(5)

    server_sock.settimeout(0.5)

    print(
        f"[*] TCP Server listening "
        f"on port {port}..."
    )

    try:
        while running:

            try:
                conn, addr = server_sock.accept()

            except socket.timeout:
                continue

            client_thread = threading.Thread(
                target=handle_client,
                args=(conn, addr),
                daemon=True
            )

            client_thread.start()

    finally:
        server_sock.close()

        print(
            "[*] Server socket closed."
        )

        print(
            "[*] Server stopped."
        )


if __name__ == "__main__":
    main()