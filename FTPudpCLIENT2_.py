import hashlib
import math
import os
import socket
import struct
import sys
import time


# ============================================================
# CONFIGURATION
# ============================================================

CHUNK_SIZE = 1000

TIMEOUT = 0.5

MAX_RETRIES = 10
MAX_CONTROL_RETRIES = 5

BUFFER = 1024


# ============================================================
# CONTROL MESSAGE
# ============================================================

def send_control(sock, message, server_addr):
    sock.sendto(
        message.encode("ascii"),
        server_addr
    )


def receive_control(sock):
    data, _ = sock.recvfrom(BUFFER)

    try:
        return data.decode(
            "ascii"
        ).strip()

    except UnicodeDecodeError:
        return None


def reliable_handshake(
    sock,
    message,
    server_addr,
    expected_prefixes
):
    """
    Send a control message.
    Wait 0.5 seconds for a valid response.
    Retry up to 5 times.
    """

    sock.settimeout(TIMEOUT)

    for attempt in range(MAX_CONTROL_RETRIES):

        send_control(
            sock,
            message,
            server_addr
        )

        try:

            response = receive_control(
                sock
            )

            if response is None:
                continue

            if any(
                response.startswith(prefix)
                for prefix in expected_prefixes
            ):

                return response

        except socket.timeout:

            print(
                f"[!] No response, retrying "
                f"({attempt + 1}/"
                f"{MAX_CONTROL_RETRIES})"
            )

    return None


# ============================================================
# PUT
# ============================================================

def handle_put(sock, server_addr, filename):

    if not os.path.isfile(filename):

        print(
            f"[-] File '{filename}' not found."
        )

        return

    basename = os.path.basename(filename)

    filesize = os.path.getsize(filename)

    if filesize > 0:

        total_chunks = math.ceil(
            filesize / CHUNK_SIZE
        )

    else:

        total_chunks = 1

    with open(
        filename,
        "rb"
    ) as file:

        file_data = file.read()

    # --------------------------------------------------------
    # PUT handshake
    # --------------------------------------------------------

    request = (
        f"PUT|{basename}|"
        f"{filesize}|"
        f"{total_chunks}"
    )

    response = reliable_handshake(
        sock,
        request,
        server_addr,
        ("READY|", "ERROR|")
    )

    if response is None:

        print(
            "[-] No valid response from server."
        )

        return

    if not response.startswith("READY|0"):

        print(
            f"[-] Server rejected PUT: "
            f"{response}"
        )

        return

    print(
        f"[+] Server ready for upload: "
        f"{basename} "
        f"({filesize} bytes, "
        f"{total_chunks} chunks)"
    )

    # --------------------------------------------------------
    # Send chunks
    # --------------------------------------------------------

    start_time = time.time()

    total_retransmissions = 0

    sock.settimeout(TIMEOUT)

    for seq_num in range(total_chunks):

        start = seq_num * CHUNK_SIZE
        end = min(
            start + CHUNK_SIZE,
            filesize
        )

        chunk = file_data[start:end]

        if filesize == 0:
            chunk = b""

        is_last = (
            1
            if seq_num == total_chunks - 1
            else 0
        )

        packet = (
            struct.pack(
                "!IBH",
                seq_num,
                is_last,
                len(chunk)
            )
            + chunk
        )

        retries = 0
        acknowledged = False

        while retries < MAX_RETRIES:

            sock.sendto(
                packet,
                server_addr
            )

            try:

                ack, _ = sock.recvfrom(
                    BUFFER
                )

                if len(ack) != 4:
                    continue

                ack_seq = struct.unpack(
                    "!I",
                    ack
                )[0]

                if ack_seq == seq_num:

                    acknowledged = True

                    total_retransmissions += retries

                    if (
                        seq_num % 50 == 0
                        or is_last
                        or retries > 0
                    ):

                        print(
                            f"[PUT] chunk "
                            f"{seq_num + 1}/"
                            f"{total_chunks} "
                            f"ACK received"
                            + (
                                f" after {retries} "
                                f"retransmission(s)"
                                if retries > 0
                                else ""
                            )
                        )

                    break

            except socket.timeout:

                retries += 1

                if retries < MAX_RETRIES:

                    print(
                        f"[PUT] Timeout chunk "
                        f"{seq_num}; "
                        f"retry {retries}/"
                        f"{MAX_RETRIES}"
                    )

        if not acknowledged:

            print(
                f"Transfer failed: no ACK for chunk "
                f"{seq_num} after {MAX_RETRIES} retries"
            )

            return

    elapsed = time.time() - start_time

    print(
        f"[PUT] All {total_chunks} chunks uploaded."
    )

    print(
        f"[PUT] Retransmissions: "
        f"{total_retransmissions}"
    )

    # --------------------------------------------------------
    # MD5
    # --------------------------------------------------------

    md5_hash = hashlib.md5(
        file_data
    ).hexdigest()

    done_message = f"DONE|{md5_hash}"

    # --------------------------------------------------------
    # Reliable DONE
    # --------------------------------------------------------

    verified = False

    for attempt in range(MAX_CONTROL_RETRIES):

        send_control(
            sock,
            done_message,
            server_addr
        )

        print(
            f"[PUT] Sent DONE "
            f"({attempt + 1}/"
            f"{MAX_CONTROL_RETRIES})"
        )

        sock.settimeout(TIMEOUT)

        try:

            response = receive_control(
                sock
            )

        except socket.timeout:

            continue

        if response == "VERIFIED":

            verified = True

            elapsed = time.time() - start_time

            throughput = (
                filesize / elapsed
                if elapsed > 0
                else 0
            )

            print(
                f"[PUT] VERIFIED | "
                f"file={basename} | "
                f"time={elapsed:.3f}s | "
                f"retransmissions="
                f"{total_retransmissions} | "
                f"throughput="
                f"{throughput / 1024:.2f} KB/s"
            )

            break

        if response == "MISMATCH":

            print(
                "[PUT] Integrity: MISMATCH"
            )

            return

        if response and response.startswith(
            "ERROR|"
        ):

            print(
                f"[-] Server error: "
                f"{response}"
            )

            return

    if not verified:

        print(
            "[-] No verification response "
            "from server."
        )


# ============================================================
# GET
# ============================================================

def handle_get(sock, server_addr, filename):

    basename = os.path.basename(filename)

    # --------------------------------------------------------
    # GET handshake
    # --------------------------------------------------------

    response = reliable_handshake(
        sock,
        f"GET|{basename}|0",
        server_addr,
        ("READY|", "ERROR|")
    )

    if response is None:

        print(
            "[-] No valid response from server."
        )

        return

    if not response.startswith("READY|"):

        print(
            f"[-] Server error: {response}"
        )

        return

    parts = response.split("|")

    if len(parts) != 3:

        print(
            f"[-] Invalid READY response: "
            f"{response}"
        )

        return

    try:

        filesize = int(parts[1])
        total_chunks = int(parts[2])

    except ValueError:

        print(
            f"[-] Invalid file information: "
            f"{response}"
        )

        return

    expected_chunks = (
        1
        if filesize == 0
        else math.ceil(
            filesize / CHUNK_SIZE
        )
    )

    if total_chunks != expected_chunks:

        print(
            "[-] Invalid chunk count from server."
        )

        return

    print(
        f"[+] Downloading {basename}: "
        f"{filesize} bytes, "
        f"{total_chunks} chunks"
    )

    expected_seq = 0

    received_data = bytearray()

    start_time = time.time()

    # --------------------------------------------------------
    # Receive DATA
    # --------------------------------------------------------

    sock.settimeout(TIMEOUT)

    while expected_seq < total_chunks:

        try:

            packet, _ = sock.recvfrom(
                BUFFER
            )

        except socket.timeout:

            # The server is responsible for retransmitting
            # the current DATA packet.
            print(
                f"[GET] Waiting for "
                f"chunk {expected_seq} "
                f"retransmission..."
            )

            continue

        # ----------------------------------------------------
        # A DONE received early is ignored.
        # ----------------------------------------------------

        if packet.startswith(b"DONE|"):

            continue

        if len(packet) < 7:
            continue

        try:

            seq_num, is_last, data_len = (
                struct.unpack(
                    "!IBH",
                    packet[:7]
                )
            )

        except struct.error:

            continue

        if is_last not in (0, 1):
            continue

        if data_len > CHUNK_SIZE:
            continue

        if len(packet) != 7 + data_len:
            continue

        chunk = packet[
            7:7 + data_len
        ]

        # ----------------------------------------------------
        # Correct packet
        # ----------------------------------------------------

        if seq_num == expected_seq:

            received_data.extend(
                chunk
            )

            sock.sendto(
                struct.pack(
                    "!I",
                    seq_num
                ),
                server_addr
            )

            print(
                f"[GET] Received chunk "
                f"{seq_num + 1}/"
                f"{total_chunks}"
            )

            expected_seq += 1

        # ----------------------------------------------------
        # Duplicate
        # ----------------------------------------------------

        elif seq_num < expected_seq:

            sock.sendto(
                struct.pack(
                    "!I",
                    seq_num
                ),
                server_addr
            )

            print(
                f"[GET] Duplicate chunk "
                f"{seq_num}; ACK resent"
            )

        # ----------------------------------------------------
        # Out-of-order
        # ----------------------------------------------------

        else:

            print(
                f"[GET] Out-of-order chunk "
                f"{seq_num}, expected "
                f"{expected_seq}"
            )

            # No ACK is sent.

    # --------------------------------------------------------
    # Verify received size
    # --------------------------------------------------------

    if len(received_data) != filesize:

        print(
            f"[-] Size mismatch: "
            f"expected {filesize}, "
            f"received {len(received_data)}"
        )

        return

    # --------------------------------------------------------
    # Wait for DONE|MD5
    # --------------------------------------------------------

    remote_md5 = None

    for attempt in range(MAX_CONTROL_RETRIES):

        sock.settimeout(TIMEOUT)

        try:

            packet, _ = sock.recvfrom(
                BUFFER
            )

        except socket.timeout:

            print(
                f"[GET] Waiting for DONE "
                f"({attempt + 1}/"
                f"{MAX_CONTROL_RETRIES})"
            )

            continue

        try:

            message = packet.decode(
                "ascii"
            ).strip()

        except UnicodeDecodeError:

            continue

        if not message.startswith("DONE|"):
            continue

        parts = message.split("|", 1)

        if len(parts) != 2:
            continue

        remote_md5 = parts[1].strip()

        local_md5 = hashlib.md5(
            received_data
        ).hexdigest()

        if local_md5.lower() == remote_md5.lower():

            target_path = (
                f"downloaded_{basename}"
            )

            with open(
                target_path,
                "wb"
            ) as file:

                file.write(
                    received_data
                )

            # ------------------------------------------------
            # VERIFIED
            # ------------------------------------------------

            send_control(
                sock,
                "VERIFIED",
                server_addr
            )

            elapsed = (
                time.time() - start_time
            )

            throughput = (
                filesize / elapsed
                if elapsed > 0
                else 0
            )

            print(
                f"[GET] VERIFIED | "
                f"file={basename} | "
                f"time={elapsed:.3f}s | "
                f"throughput="
                f"{throughput / 1024:.2f} KB/s"
            )

            print(
                f"[+] Saved {target_path}"
            )

            return

        else:

            send_control(
                sock,
                "MISMATCH",
                server_addr
            )

            print(
                "[GET] Integrity: MISMATCH"
            )

            print(
                f"    Expected MD5: "
                f"{remote_md5}"
            )

            print(
                f"    Local MD5: "
                f"{local_md5}"
            )

            return

    print(
        "[-] No DONE/MD5 message "
        "received from server."
    )


# ============================================================
# LIST
# ============================================================

def handle_list(sock, server_addr):

    response = reliable_handshake(
        sock,
        "LIST",
        server_addr,
        ("OK|", "ERROR|")
    )

    if response is None:

        print(
            "[-] No response from server."
        )

        return

    if not response.startswith("OK|"):

        print(
            f"[-] LIST failed: "
            f"{response}"
        )

        return

    parts = response.split(
        "|",
        2
    )

    if len(parts) < 2:

        print(
            "[-] Invalid LIST response."
        )

        return

    try:

        count = int(parts[1])

    except ValueError:

        print(
            "[-] Invalid file count."
        )

        return

    print(
        f"\nServer Files ({count}):"
    )

    if (
        len(parts) == 3
        and parts[2]
    ):

        for entry in parts[2].split(";"):

            print(
                f"  - {entry}"
            )

    else:

        print(
            "  No files."
        )

    print()


# ============================================================
# MAIN
# ============================================================

def main():

    if len(sys.argv) != 3:

        print(
            "Usage: "
            "python UDPFTPClient.py "
            "<server_ip> <server_port>"
        )

        sys.exit(1)

    try:

        server_addr = (
            sys.argv[1],
            int(sys.argv[2])
        )

    except ValueError:

        print(
            "[-] Invalid server port."
        )

        sys.exit(1)

    sock = socket.socket(
        socket.AF_INET,
        socket.SOCK_DGRAM
    )

    try:

        print(
            f"[*] UDP FTP client connected to "
            f"{server_addr[0]}:"
            f"{server_addr[1]}"
        )

        print(
            "[*] Commands: "
            "put <file>, get <file>, "
            "list, quit"
        )

        while True:

            try:

                cmd_input = input(
                    "udp-ftp> "
                ).strip()

            except EOFError:

                break

            if not cmd_input:
                continue

            parts = cmd_input.split(
                maxsplit=1
            )

            command = parts[0].lower()

            # ------------------------------------------------
            # PUT
            # ------------------------------------------------

            if (
                command == "put"
                and len(parts) == 2
            ):

                handle_put(
                    sock,
                    server_addr,
                    parts[1]
                )

            # ------------------------------------------------
            # GET
            # ------------------------------------------------

            elif (
                command == "get"
                and len(parts) == 2
            ):

                handle_get(
                    sock,
                    server_addr,
                    parts[1]
                )

            # ------------------------------------------------
            # LIST
            # ------------------------------------------------

            elif command == "list":

                handle_list(
                    sock,
                    server_addr
                )

            # ------------------------------------------------
            # QUIT
            # ------------------------------------------------

            elif command == "quit":

                print(
                    "[*] Client exiting."
                )

                break

            else:

                print(
                    "Commands:"
                )

                print(
                    "  put <file>"
                )

                print(
                    "  get <file>"
                )

                print(
                    "  list"
                )

                print(
                    "  quit"
                )

    finally:

        sock.close()


if __name__ == "__main__":
    main()