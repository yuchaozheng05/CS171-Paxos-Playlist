import json
import random
from pathlib import Path

ROOT = Path(__file__).resolve().parent
RUNTIME = ROOT / ".paxos"
NODES = (1, 2, 3, 4, 5)
CLUSTER = str(ROOT)
FRAME_LIMIT = 65536

def address(node):
    return "127.0.0.1", 17100 + node


def delay_range():
    return 2, 3

def delay():
    return random.uniform(2, 3)

def preference(node, song):
    digit = str(song)[node - 1]
    if digit == "1" or digit == "2":
        return "ADD"
    if digit == "3" or digit == "4":
        return "DELETE"
    return None

def frame(message):
    data = json.dumps(message) + "\n"
    return data.encode("utf-8")

def read_message(connection):
    with connection.makefile("rb") as stream:
        line = stream.readline(FRAME_LIMIT)
    if not line:
        return None
    return json.loads(line)

def write_atomic(path, text):
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(text, encoding="utf-8")
    temp.replace(path)
