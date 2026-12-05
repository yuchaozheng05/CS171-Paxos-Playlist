import fcntl
import socket
import subprocess
import sys
import time

from common import CLUSTER, NODES, ROOT, RUNTIME
from common import address, delay, delay_range, frame, read_message


def command_message(node, command):
    message = {
        "type": "COMMAND",
        "cluster": CLUSTER,
        "to": node,
        "command": command
    }
    return message

def request(node, message):
    if message["command"] != "pause":
        time.sleep(delay())

    low, high = delay_range()
    with socket.create_connection(address(node), timeout=0.8) as connection:
        connection.settimeout(high + 2)
        connection.sendall(frame(message))
        reply = read_message(connection)

    if reply is None:
        raise ConnectionError("Node did not reply")

    return reply

def running(node):
    path = RUNTIME / f"node_{node}.lock"
    with path.open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return False
        except BlockingIOError:
            return True

def ready(node):
    path = RUNTIME / f"ready_{node}.txt"

    if not path.exists():
        return False

    port = address(node)[1]

    if path.read_text().strip() == str(port):
        return running(node)

    return False


def start():
    children = []
    try:
        for node in NODES:
            if ready(node):
                continue

            if running(node):
                raise RuntimeError("Run make killall first")

            path = RUNTIME / f"ready_{node}.txt"
            path.unlink(missing_ok=True)

            log_path = RUNTIME / f"process_{node}.log"

            with log_path.open("ab") as log:
                child = subprocess.Popen(
                    [sys.executable, str(ROOT / "node.py"), str(node)],
                    cwd=ROOT,
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=log,
                    start_new_session=True
                )

            children.append((node, child))

        deadline = time.monotonic() + 5

        while time.monotonic() < deadline:
            for node, child in children:
                if child.poll() is not None:
                    raise RuntimeError(
                        f"Node {node} failed to start. "
                        f"Check .paxos/process_{node}.log"
                    )

            all_ready = True

            for node in NODES:
                if not ready(node):
                    all_ready = False

            if all_ready:
                print("All five nodes started.")
                return

            time.sleep(0.05)

        raise RuntimeError("Some nodes failed to start")

    except (Exception, KeyboardInterrupt):
        for node, child in children:
            if child.poll() is None:
                child.terminate()

        for node, child in children:
            try:
                child.wait(timeout=3)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()

        raise

def killall():
    schedule = []
    now = time.monotonic()

    for node in NODES:
        if running(node):
            send_at = now + delay()
            schedule.append((send_at, node))

    schedule.sort()

    for send_at, node in schedule:
        remaining = send_at - time.monotonic()

        if remaining > 0:
            time.sleep(remaining)

        message = command_message(node, "shutdown")

        try:
            with socket.create_connection(address(node), timeout=0.8) as connection:
                connection.sendall(frame(message))
        except OSError:
            pass

    deadline = time.monotonic() + 5

    while time.monotonic() < deadline:
        all_stopped = True

        for node in NODES:
            if running(node):
                all_stopped = False

        if all_stopped:
            print("All nodes stopped.")
            return

        time.sleep(0.05)

    raise RuntimeError("Some nodes are still running")


def clean():
    locks = []

    try:
        for node in NODES:
            path = RUNTIME / f"node_{node}.lock"
            lock = path.open("a")
            locks.append(lock)

            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise RuntimeError("Run make killall first")

        for node in NODES:
            files = [
                ROOT / f"playlist_{node}.txt",
                ROOT / f"changes_{node}.log",
                ROOT / f"messages_{node}.log",
                RUNTIME / f"state_{node}.json",
                RUNTIME / f"process_{node}.log",
                RUNTIME / f"ready_{node}.txt"
            ]

            for path in files:
                path.unlink(missing_ok=True)

                temp = path.with_suffix(path.suffix + ".tmp")
                temp.unlink(missing_ok=True)

    finally:
        for lock in locks:
            lock.close()

    print("All output files removed.")


def main():
    args = sys.argv[1:]

    if len(args) == 0:
        raise ValueError("Please enter a command")

    command = args[0]

    RUNTIME.mkdir(exist_ok=True)

    if command in ("start", "killall", "clean"):
        path = RUNTIME / "control.lock"

        with path.open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)

            if command == "start":
                start()

            elif command == "killall":
                killall()

            elif command == "clean":
                clean()

        return

    if command not in ("add", "delete", "pause", "resume"):
        raise ValueError("Unknown command")

    if command == "add" or command == "delete":
        expected = 3
    else:
        expected = 2

    if len(args) != expected:
        raise ValueError("Invalid number of arguments")

    node = int(args[1])

    if node not in NODES:
        raise ValueError("Node must be between 1 and 5")

    message = command_message(node, command)

    if command == "add" or command == "delete":
        message["command"] = "propose_song"
        message["op"] = command.upper()
        message["song"] = int(args[2])

    reply = request(node, message)

    if not reply["ok"]:
        raise RuntimeError(reply["message"])

    print(reply["message"])


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError) as error:
        print(error)
        sys.exit(1)