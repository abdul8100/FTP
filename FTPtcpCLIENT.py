import socket
from sys import argv
import sys
import os
recv_buffer=b""
def expect_ok(client_socket, operation):
    response = receive_response(client_socket)

    parts = response.split(maxsplit=1)

    if not parts:
        raise ConnectionError(
            f"No response from server for {operation}."
        )

    if parts[0] == "ERR":
        message = parts[1] if len(parts) > 1 else "Unknown error"
        print(f"[-] Server error during {operation}: {message}")
        return None

    if parts[0] != "OK":
        print(f"[-] Unexpected response during {operation}: {response}")
        return None

    return parts[1] if len(parts) > 1 else ""

def list_files(client_socket):
    client_socket.sendall(b"LIST\n")

    print("Listing files on the server...")

    response = receive_response(client_socket)

    parts = response.split()

    if len(parts) != 2 or parts[0] != "OK":
        print(f"[-] Invalid LIST response: {response}")
        return

    number_of_files = int(parts[1])

    for _ in range(number_of_files):
        response = receive_response(client_socket)
        print(response)
def receive_response(client_socket):
    global recv_buffer

    while b"\n" not in recv_buffer:
        data = client_socket.recv(1024)

        if not data:
            raise ConnectionError("Server disconnected.")

        recv_buffer += data

    line, recv_buffer = recv_buffer.split(b"\n", 1)

    return line.decode("ascii").strip()
def recv_bytes(client_socket,num_bytes):
    global recv_buffer
    data=b""
    if recv_buffer:
        take=min(num_bytes,len(recv_buffer))
        data+=recv_buffer[:take]    
        recv_buffer=recv_buffer[take:]
        while len(data)<num_bytes:
            chunk=client_socket.recv(num_bytes-len(data))
            if not chunk:
                break
            data+=chunk
    return data
def get_file(client_socket, filename):
    command=f"GET {filename}\n"
    client_socket.sendall(command.encode())
    result=expect_ok(client_socket,"GET")
    if result is None:
        return
    try:
        file_size=int(result)
    except ValueError:
        raise ValueError(f"[-] Invalid file size received from server: {result}")
    print(f"[+] Server response: {result}")
    try:
        file_size=int(result)
    except ValueError:
        raise ValueError(f"[-] Invalid file size received from server: {result}")
    print(f"[+] Downloading {filename} ({file_size} bytes)...")
    received=0
    with open(filename,"wb") as f:
        while received<file_size:
            data=recv_bytes(client_socket, min(1024, file_size - received))
            if not data:
                break
            f.write(data)
            received+=len(data)
    print(f"[+] Download of {filename} completed.")
    
def put_file(client_socket, filename):
    if not os.path.isfile(filename):
        print(f"[-] File {filename} does not exist.")
        return
    file_size=os.path.getsize(filename)
    command=f"PUT {filename} {file_size}\n"
    client_socket.sendall(command.encode())
    print(f"[+] Uploading {filename} ({file_size} bytes)...")
    sent=0
    with open(filename,"rb") as f:
        while sent<file_size:
            data=f.read(1024)
            if not data:
                break
            client_socket.sendall(data)
            sent+=len(data)
    print(f"[+] Upload of {filename} completed.")
    result=expect_ok(client_socket,"PUT")
    if result is not None:
        try:
            confirmed_size=int(result)
            print(f"[+] Server response: {result}")
        except ValueError:
            print(f"[-] Invalid file size received from server: {result}")
        if confirmed_size == file_size:
            print(f"[+] File {filename} uploaded successfully.")
        else:
            print(f"[-] File {filename} upload failed. Expected {file_size} bytes, but received {confirmed_size} bytes.")
def main():
    if len(sys.argv)!=3:
        print("Usage: python FTPClient.py <server_ip> <server_port>")
        sys.exit(1)
    server_ip=argv[1]
    server_port=int(argv[2])
    client_socket=socket.socket(socket.AF_INET,socket.SOCK_STREAM)
    try:
        client_socket.connect((server_ip,server_port))
        print(f"Connected to FTP server at {server_ip}:{server_port}")
        while True:
            command=input("ftp> ").strip()
            parts=command.split(maxsplit=1)
            operation=parts[0].lower()
            if operation=="quit":
                client_socket.sendall(b"QUIT\n")
                try:
                    response=receive_response(client_socket)
                    print(f"Server response: {response}")
                except ConnectionError:
                    pass
                print("Disconnected from the server.")
                break
            elif operation=="list":
                list_files(client_socket)
            elif operation=="put":
                if len(parts)!=2:
                    print("Usage: put <filename>")
                    continue
                else:
                    put_file(client_socket, parts[1])
            elif operation=="get":
                if len(parts)!=2:
                    print("Usage: get <filename>")
                    continue
                else:
                    get_file(client_socket, parts[1])
            else:
                print("Unknown command. Available commands: list, put <filename>, get <filename>, quit")
    except ConnectionError as e:
        print(f"[-] Connection error: {e}")
    except ValueError as e:
        print(f"[-] Value error: {e}")
    except KeyboardInterrupt:
        print("\n[-] Client interrupted. Exiting...")
    finally:
        client_socket.close()
if __name__=="__main__":
    main()