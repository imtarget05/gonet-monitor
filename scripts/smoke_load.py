"""Reconcile a bounded synthetic TCP/UDP workload against the local journal."""

import collections
import json
import pathlib
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import URLError
from urllib.request import urlopen


def free_port(kind):
    with socket.socket(socket.AF_INET, kind) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def read_metrics(url):
    with urlopen(url, timeout=1) as response:
        values = {}
        for line in response.read().decode().splitlines():
            if line and not line.startswith("#"):
                name, value = line.split()
                values[name] = int(value)
        return values


def run(binary):
    events_per_protocol = 5000
    batch_size = 10
    batch_count = events_per_protocol // batch_size
    with tempfile.TemporaryDirectory() as work:
        history = pathlib.Path(work) / "events.jsonl"
        tcp_port = free_port(socket.SOCK_STREAM)
        udp_port = free_port(socket.SOCK_DGRAM)
        metrics_port = free_port(socket.SOCK_STREAM)
        command = [
            binary,
            "-tcp",
            f"127.0.0.1:{tcp_port}",
            "-udp",
            f"127.0.0.1:{udp_port}",
            "-metrics",
            f"127.0.0.1:{metrics_port}",
            "-threshold",
            "20000",
            "-history",
            str(history),
        ]
        process = subprocess.Popen(
            command, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE
        )
        try:
            metrics_url = f"http://127.0.0.1:{metrics_port}/metrics"
            deadline = time.monotonic() + 10
            while True:
                try:
                    read_metrics(metrics_url)
                    break
                except URLError:
                    if process.poll() is not None or time.monotonic() >= deadline:
                        raise RuntimeError("metrics endpoint did not become ready")
                    time.sleep(0.05)

            expected = collections.Counter()
            with (
                socket.create_connection(("127.0.0.1", tcp_port), timeout=5) as tcp,
                socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp,
            ):
                for batch in range(batch_count):
                    frames = []
                    for offset in range(batch_size):
                        sequence = batch * batch_size + offset + 1
                        tcp_size = sequence
                        frames.append(b"x" * tcp_size + b"\n")
                        expected[("tcp", tcp_size)] += 1
                    tcp.sendall(b"".join(frames))

                    for offset in range(batch_size):
                        sequence = batch * batch_size + offset + 1
                        udp_size = sequence
                        udp.sendto(b"u" * udp_size, ("127.0.0.1", udp_port))
                        expected[("udp", udp_size)] += 1

                    target = (batch + 1) * batch_size * 2
                    batch_deadline = time.monotonic() + 15
                    while time.monotonic() < batch_deadline:
                        current = read_metrics(metrics_url)
                        if current["gonet_events_processed_total"] >= target:
                            break
                        if current["gonet_events_dropped_total"]:
                            raise RuntimeError(f"queue dropped events: {current}")
                        time.sleep(0.01)
                    else:
                        raise RuntimeError(
                            f"processing timed out at batch {batch}: {current}"
                        )

            current = read_metrics(metrics_url)
            process.terminate()
            stderr = process.communicate(timeout=10)[1]
            if process.returncode != 0:
                raise RuntimeError(stderr.decode())

            records = [json.loads(line) for line in history.read_text().splitlines()]
            events = [row["event"] for row in records if row.get("type") == "event"]
            actual = collections.Counter(
                (event["protocol"], event["bytes"]) for event in events
            )
            if len(events) != 10_000 or actual != expected:
                raise AssertionError(
                    f"journal mismatch: events={len(events)}, "
                    f"missing={expected - actual}, unexpected={actual - expected}"
                )
            counters = {
                name: current[name]
                for name in (
                    "gonet_events_received_total",
                    "gonet_events_enqueued_total",
                    "gonet_events_dropped_total",
                    "gonet_events_processed_total",
                    "gonet_tcp_connections_rejected_total",
                    "gonet_tcp_framing_errors_total",
                )
            }
            if (
                counters["gonet_events_received_total"] != 10_000
                or counters["gonet_events_enqueued_total"] != 10_000
                or counters["gonet_events_processed_total"] != 10_000
                or counters["gonet_events_dropped_total"] != 0
                or counters["gonet_tcp_connections_rejected_total"] != 0
                or counters["gonet_tcp_framing_errors_total"] != 0
            ):
                raise AssertionError(f"ingest counters did not reconcile: {counters}")
            print(
                "PASS: reconciled 10,000 uniquely size-coded local events "
                "(5,000 TCP frames + 5,000 UDP datagrams); "
                f"journal matched all identities; counters={counters}"
            )
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate(timeout=10)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(f"usage: {pathlib.Path(sys.argv[0]).name} <monitor-binary>")
    run(str(pathlib.Path(sys.argv[1]).resolve()))
