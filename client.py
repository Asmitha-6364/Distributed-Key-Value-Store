import json
import socket

HOST = "127.0.0.1"
PORT = 9000


def send_request(command: str, key: str, value=None, host: str = HOST, port: int = PORT):
    payload = {"cmd": command, "key": key}
    if value is not None:
        payload["value"] = value

    with socket.create_connection((host, port)) as sock:
        sock.sendall((json.dumps(payload) + "\n").encode("utf-8"))

        response = b""
        while not response.endswith(b"\n"):
            chunk = sock.recv(4096)
            if not chunk:
                break
            response += chunk

        return json.loads(response.decode("utf-8"))


if __name__ == "__main__":
    print(send_request("PUT", "x", "y", host=HOST, port=PORT))
    print(send_request("GET", "x", host=HOST, port=PORT))
    print(send_request("DEL", "x", host=HOST, port=PORT))
    print(send_request("GET", "x", host=HOST, port=PORT))
