"""Exercise the built CLI against localhost, including journal reopen."""
import json
import pathlib
import signal
import socket
import subprocess
import sys
import tempfile
import time


def free_port(kind):
    with socket.socket(socket.AF_INET, kind) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def read_records(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def run_session(binary, history, existing_count, expect_alert):
    tcp_port, udp_port = free_port(socket.SOCK_STREAM), free_port(socket.SOCK_DGRAM)
    command = [binary, "-tcp", f"127.0.0.1:{tcp_port}",
               "-udp", f"127.0.0.1:{udp_port}", "-threshold", "2",
               "-window", "30s", "-history", str(history)]
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
        try:
            deadline = time.monotonic() + 5
            while True:
                try:
                    with socket.create_connection(("127.0.0.1", tcp_port), timeout=0.1) as client:
                        client.sendall(b"tcp\n")
                    break
                except OSError:
                    if proc.poll() is not None or time.monotonic() >= deadline:
                        raise
                    time.sleep(0.05)
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as client:
                client.sendto(b"udp", ("127.0.0.1", udp_port))
            while time.monotonic() < deadline:
                try:
                    records = read_records(history)
                    expected_records = 3 if expect_alert else 2
                    if len(records) >= existing_count + expected_records:
                        break
                except (FileNotFoundError, json.JSONDecodeError):
                    pass
                time.sleep(0.025)
            else:
                raise AssertionError("missing expected event/alert journal records")
            expected = records[existing_count:]
            assert len(expected) == (3 if expect_alert else 2), expected
            assert {r["event"]["protocol"] for r in expected if r["type"] == "event"} == {"tcp", "udp"}
            assert [r["alert"]["count"] for r in expected if r["type"] == "alert"] == ([2] if expect_alert else [])
            proc.send_signal(signal.SIGTERM)
            stdout, stderr = proc.communicate(timeout=5)
            assert proc.returncode == 0, stderr.decode()
            assert [json.loads(line) for line in stdout.splitlines()] == expected
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.communicate(timeout=5)


def main():
    binary = str(pathlib.Path(sys.argv[1]).resolve())
    with tempfile.TemporaryDirectory() as work:
        history = pathlib.Path(work) / "history.jsonl"
        run_session(binary, history, 0, True)
        first = read_records(history)
        run_session(binary, history, 3, False)
        final = read_records(history)
        assert final[:3] == first
        assert len(final) == 5
        print("PASS: TCP/UDP events persisted, stdout matched, restart replayed alert state")


if __name__ == "__main__":
    main()
