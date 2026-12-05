
import sys
import fcntl
import json
import signal
import socket
import time

from common import CLUSTER, NODES, ROOT, RUNTIME, address, delay
from common import frame, preference, read_message, write_atomic

PROMISES_NEEDED = 2
VOTES_NEEDED = 3
ACCEPTS_NEEDED = 4
SYNC_BATCH = 64

LOG_NAMES = {
    "ballot": "ballot_num",
    "index": "log_index",
    "accepted_ballot": "accept_num",
    "accepted_value": "accept_op",
    "value": "O",
}


def can_apply(playlist, operation):
    verb, song = operation

    if verb == "ADD":
        return song not in playlist

    return song in playlist


def log_fields(record, omit=()):
    fields = []
    names = list(record)

    if "ballot" in record and "index" in record:
        names.remove("ballot")
        names.remove("index")
        names = ["ballot", "index"] + names

    for name in names:
        if name in omit:
            continue

        value = record[name]

        if name in ("value", "accepted_value") and value is not None:
            verb, song = value
            value = f"{verb.lower()} {song}"

        elif name == "accepted_ballot" and value == 0:
            value = None

        elif name == "vote":
            if value:
                value = "YES"
            else:
                value = "NO"

        fields.append(f"{LOG_NAMES.get(name, name)}={value}")

    return "   ".join(fields)


class Proposal:
    def __init__(self, index, ballot, operation):
        self.index = index
        self.ballot = ballot
        self.requested = operation
        self.value = operation
        self.phase = "PREPARE"
        self.deadline = 0
        self.promises = {}
        self.votes = {}
        self.accepted = set()

    def fields(self):
        return {
            "index": self.index,
            "ballot": self.ballot,
            "value": self.value
        }


class Student:
    def __init__(self, node):
        self.id = node
        self.paused = False
        self.running = True
        self.active = None
        self.outbox = []
        self.replies = []

        self.vote_timeout = 21
        self.phase_timeout = 49
        self.sync_interval = 8
        self.next_sync = time.monotonic() + self.sync_interval

        self.state_path = RUNTIME / f"state_{node}.json"
        self.message_path = ROOT / f"messages_{node}.log"

        state = {}

        if self.state_path.exists():
            state = json.loads(self.state_path.read_text())

        self.slots = state.get("slots", {})
        self.decisions = state.get("decisions", {})
        self.next_index = 0
        self.playlist = set()

        self.apply_decisions()
        self.publish()
        self.log({"event": "started"})

    def slot(self, index):
        key = str(index)

        if key not in self.slots:
            self.slots[key] = {
                "seen": 0,
                "promised": 0,
                "accepted_ballot": 0,
                "accepted_value": None
            }

        return self.slots[key]

    def save(self):
        state = {
            "slots": self.slots,
            "decisions": self.decisions
        }

        write_atomic(self.state_path, json.dumps(state) + "\n")

    def apply_decisions(self):
        while str(self.next_index) in self.decisions:
            ballot, operation = self.decisions[str(self.next_index)]

            if not can_apply(self.playlist, operation):
                raise RuntimeError(
                    f"Invalid decision at index {self.next_index}"
                )

            verb, song = operation

            if verb == "ADD":
                self.playlist.add(song)
            else:
                self.playlist.remove(song)

            self.next_index += 1

    def publish(self):
        songs = []

        for song in sorted(self.playlist):
            songs.append(f"{song}\n")

        changes = []

        for index in range(self.next_index):
            ballot, operation = self.decisions[str(index)]
            verb, song = operation
            changes.append(f"{index} {verb} {song}\n")

        write_atomic(
            ROOT / f"playlist_{self.id}.txt",
            "".join(songs)
        )

        write_atomic(
            ROOT / f"changes_{self.id}.log",
            "".join(changes)
        )

    def write_log(self, line):
        with self.message_path.open("a", encoding="utf-8") as stream:
            stream.write(f"{line.rstrip()}   time={time.time():.3f}\n")

    def log(self, record):
        event = record["event"]
        fields = log_fields(record, ("event",))

        self.write_log(f"{self.id}: {event}   {fields}")

    def log_message(self, direction, peer, message):
        if direction == "SEND":
            arrow = "-->"
        else:
            arrow = "<--"

        kind = message["type"]

        if kind == "VOTE_REQUEST":
            kind = "VOTE REQUEST"

        fields = log_fields(
            message, ("type", "from", "to", "cluster")
        )

        self.write_log(
            f"{self.id} {arrow} {peer}: {kind:<13}   {fields}"
        )

    def send(self, peer, kind, fields):
        if self.paused:
            return

        message = {
            "type": kind,
            "from": self.id,
            "to": peer,
            "cluster": CLUSTER
        }

        message.update(fields)

        send_at = time.monotonic()

        # Messages to other nodes have a random delay.
        if peer != self.id:
            send_at += delay()

        self.outbox.append((send_at, peer, message))

    def broadcast(self, kind, fields):
        for peer in NODES:
            self.send(peer, kind, fields)

    def send_due_messages(self, now):
        ready = []
        waiting = []

        for item in self.outbox:
            send_at, peer, message = item

            if send_at <= now:
                ready.append((peer, message))
            else:
                waiting.append(item)

        self.outbox = waiting

        for peer, message in ready:
            if peer == self.id:
                self.log_message("SEND", peer, message)
                self.receive(message)
                continue

            try:
                with socket.create_connection(
                    address(peer), timeout=0.5
                ) as connection:
                    connection.sendall(frame(message))

                self.log_message("SEND", peer, message)

            except OSError:
                self.log({
                    "event": "send_failed",
                    "peer": peer,
                    "type": message["type"],
                    "index": message.get("index")
                })

    def send_due_replies(self, now):
        waiting = []

        for item in self.replies:
            send_at, connection, reply = item

            if send_at > now:
                waiting.append(item)
                continue

            try:
                connection.sendall(frame(reply))
                self.log_message("SEND", "CLI", reply)

            except OSError:
                pass

            finally:
                connection.close()

        self.replies = waiting

    def read_connection(self, connection):
        keep_open = False

        try:
            connection.settimeout(0.5)
            message = read_message(connection)

            if not isinstance(message, dict):
                return

            if message.get("cluster") != CLUSTER:
                return

            if message.get("to") != self.id:
                return

            if message.get("type") == "COMMAND":
                self.log_message("RECV", "CLI", message)

                if message.get("command") == "shutdown":
                    self.running = False
                    return

                reply = self.command(message)

                reply["type"] = "COMMAND_REPLY"
                reply["command"] = message.get("command")

                send_at = time.monotonic() + delay()

                self.replies.append(
                    (send_at, connection, reply)
                )

                keep_open = True

            elif not self.paused and message.get("from") in NODES:
                self.receive(message)

        except (OSError, ValueError, TypeError, KeyError):
            return

        finally:
            if not keep_open:
                connection.close()

    def command(self, message):
        command = message.get("command")

        if command == "ping":
            return {
                "ok": True,
                "node": self.id,
                "paused": self.paused
            }

        if command == "pause":
            self.paused = True
            self.outbox.clear()
            self.log({"event": "paused"})

            return {
                "ok": True,
                "message": f"Node {self.id} paused"
            }

        if command == "resume":
            self.resume()

            return {
                "ok": True,
                "message": f"Node {self.id} online"
            }

        if command != "propose_song":
            return {
                "ok": False,
                "message": "Unknown command"
            }

        if self.paused:
            return {
                "ok": False,
                "message": f"Node {self.id} is paused"
            }

        song = message.get("song")
        verb = message.get("op")

        if type(song) is not int or not 10000 <= song <= 99999:
            return {
                "ok": False,
                "message": "Expected a five-digit song number"
            }

        if verb not in ("ADD", "DELETE"):
            return {
                "ok": False,
                "message": "Expected ADD or DELETE"
            }

        if preference(self.id, song) != verb:
            return {
                "ok": False,
                "message": f"Node {self.id} cannot propose {verb} {song}"
            }

        operation = [verb, song]

        if not can_apply(self.playlist, operation):
            return {
                "ok": False,
                "message": f"Cannot {verb} {song} with the current playlist"
            }

        if self.active is not None:
            return {
                "ok": False,
                "message": f"Node {self.id} already has a proposal in progress"
            }

        index = self.next_index
        self.begin(index, operation)

        return {
            "ok": True,
            "message": f"Node {self.id} started {verb} {song} at index {index}"
        }

    def resume(self):
        if not self.paused:
            return

        self.paused = False
        self.log({"event": "resumed"})

        self.request_sync()

        proposal = self.active

        if proposal is None:
            return

        if proposal.phase == "PREPARE":
            self.begin(proposal.index, proposal.requested)
        else:
            self.start_phase(proposal.phase)

    def begin(self, index, operation):
        slot = self.slot(index)

        round_number = slot["seen"] // 5 + 1
        ballot = round_number * 5 + self.id

        slot["seen"] = ballot
        self.save()

        self.active = Proposal(index, ballot, operation)

        self.log({
            "event": "proposal_started",
            "index": index,
            "ballot": ballot,
            "value": operation
        })

        self.start_phase("PREPARE")

    def start_phase(self, phase):
        proposal = self.active
        proposal.phase = phase

        timeout = self.phase_timeout

        if phase == "VOTE_REQUEST":
            timeout = self.vote_timeout

        proposal.deadline = time.monotonic() + timeout

        fields = proposal.fields()

        if phase == "PREPARE":
            del fields["value"]

        self.broadcast(phase, fields)

    def finish(self, event, details=None):
        proposal = self.active
        self.active = None

        record = {
            "event": event,
            "index": proposal.index,
            "ballot": proposal.ballot
        }

        if details is not None:
            record.update(details)

        self.log(record)

    def check_timeout(self, now):
        proposal = self.active

        if proposal is None:
            return

        if now < proposal.deadline:
            return

        if proposal.phase == "VOTE_REQUEST":
            self.finish("vote_timeout")

        elif self.slot(proposal.index)["seen"] > proposal.ballot:
            self.finish("ballot_preempted")
            self.begin(proposal.index, proposal.requested)

        else:
            self.finish(
                "quorum_timeout",
                {"phase": proposal.phase.lower()}
            )

    def receive(self, message):
        peer = message["from"]
        kind = message["type"]

        self.log_message("RECV", peer, message)

        if kind == "SYNC_REQUEST":
            self.send_suffix(peer, message["start"])
            return

        if kind == "SYNC_REPLY":
            self.learn(message["entries"])

            if self.next_index < message["end"]:
                self.request_sync(peer)

            return

        index = message["index"]
        ballot = message["ballot"]

        if kind == "DECIDE":
            self.learn([
                [index, ballot, message["value"]]
            ])

            if index >= self.next_index:
                self.request_sync(peer)

            return

        if str(index) in self.decisions:
            if kind in ("PREPARE", "ACCEPT"):
                chosen_ballot, value = self.decisions[str(index)]

                self.send(peer, "DECIDE", {
                    "index": index,
                    "ballot": chosen_ballot,
                    "value": value
                })

            return

        slot = self.slot(index)

        highest_seen = max(ballot, message.get("promised", 0))

        if highest_seen > slot["seen"]:
            slot["seen"] = highest_seen
            self.save()

        fields = {
            "index": index,
            "ballot": ballot
        }

        if kind == "PREPARE":
            self.prepare(peer, slot, fields)

        elif kind == "VOTE_REQUEST":
            verb, song = message["value"]
            choice = preference(self.id, song)

            fields["value"] = message["value"]

            if choice is None or choice == verb:
                fields["vote"] = True
            else:
                fields["vote"] = False

            self.send(peer, "VOTE_REPLY", fields)

        elif kind == "ACCEPT":
            fields["value"] = message["value"]
            self.accept(peer, slot, fields)

        else:
            self.handle_reply(peer, message)

    def prepare(self, peer, slot, fields):
        ballot = fields["ballot"]

        if ballot > slot["promised"]:
            slot["promised"] = ballot
            self.save()

            fields["accepted_ballot"] = slot["accepted_ballot"]
            fields["accepted_value"] = slot["accepted_value"]

            self.send(peer, "PROMISE", fields)

        elif ballot < slot["promised"]:
            fields["promised"] = slot["promised"]

            self.send(peer, "NACK", fields)

    def accept(self, peer, slot, fields):
        ballot = fields["ballot"]

        if ballot < slot["promised"]:
            fields["promised"] = slot["promised"]
            self.send(peer, "NACK", fields)
            return

        value = fields["value"]

        if slot["accepted_ballot"] == ballot:
            if slot["accepted_value"] != value:
                raise RuntimeError(
                    f"Two values for index {fields['index']} and ballot {ballot}"
                )

        slot["promised"] = ballot
        slot["accepted_ballot"] = ballot
        slot["accepted_value"] = value

        self.save()

        self.send(peer, "ACCEPTED", fields)

    def handle_reply(self, peer, message):
        proposal = self.active

        if proposal is None:
            return

        if message["index"] != proposal.index:
            return

        if message["ballot"] != proposal.ballot:
            return

        kind = message["type"]

        if kind == "PROMISE" and proposal.phase == "PREPARE":
            self.record_promise(peer, message)

        elif kind == "VOTE_REPLY" and proposal.phase == "VOTE_REQUEST":
            if message["value"] == proposal.value:
                self.record_vote(peer, message["vote"])

        elif kind == "ACCEPTED" and proposal.phase == "ACCEPT":
            if message["value"] == proposal.value:
                self.record_accept(peer)

    def record_promise(self, peer, message):
        proposal = self.active

        proposal.promises[peer] = (
            message["accepted_ballot"],
            message["accepted_value"]
        )

        if len(proposal.promises) < PROMISES_NEEDED:
            return

        if self.id not in proposal.promises:
            return

        highest = 0

        for ballot, value in proposal.promises.values():
            if ballot > highest:
                highest = ballot
                proposal.value = value

        if highest == 0:
            self.start_phase("VOTE_REQUEST")

        else:
            self.log({
                "event": "adopted_accepted_value",
                "index": proposal.index,
                "ballot": proposal.ballot,
                "accepted_ballot": highest,
                "value": proposal.value
            })

            self.start_phase("ACCEPT")

    def record_vote(self, peer, vote):
        proposal = self.active

        proposal.votes[peer] = vote

        yes = 0
        no = 0

        for choice in proposal.votes.values():
            if choice:
                yes += 1
            else:
                no += 1

        if yes >= VOTES_NEEDED and proposal.votes.get(self.id):
            self.start_phase("ACCEPT")

        elif no >= VOTES_NEEDED:
            self.finish("vote_rejected")

    def record_accept(self, peer):
        proposal = self.active

        proposal.accepted.add(peer)

        if len(proposal.accepted) < ACCEPTS_NEEDED:
            return

        if self.id not in proposal.accepted:
            return

        self.learn([
            [proposal.index, proposal.ballot, proposal.value]
        ])

        for node in NODES:
            if node != self.id:
                self.send(node, "DECIDE", proposal.fields())

    def learn(self, entries):
        changed = False

        for index, ballot, value in entries:
            key = str(index)

            if key in self.decisions:
                if self.decisions[key][1] != value:
                    raise RuntimeError(
                        f"Conflicting decisions at index {index}"
                    )

                continue

            self.decisions[key] = [ballot, value]

            if key in self.slots:
                del self.slots[key]

            changed = True

        if not changed:
            return

        self.save()

        first_new = self.next_index

        self.apply_decisions()

        if self.next_index > first_new:
            self.publish()

            for index in range(first_new, self.next_index):
                self.log({
                    "event": "committed",
                    "index": index,
                    "value": self.decisions[str(index)][1]
                })

        proposal = self.active

        if proposal is not None:
            if str(proposal.index) in self.decisions:
                value = self.decisions[str(proposal.index)][1]

                if proposal.requested == value:
                    self.finish(
                        "proposal_committed",
                        {"value": value}
                    )
                else:
                    self.finish(
                        "proposal_lost",
                        {"value": value}
                    )

    def request_sync(self, peer=None):
        for node in NODES:
            if node == self.id:
                continue

            if peer is None or node == peer:
                self.send(node, "SYNC_REQUEST", {
                    "start": self.next_index
                })

    def send_suffix(self, peer, start):
        end = self.next_index

        if start < 0 or start >= end:
            return

        entries = []

        last = min(end, start + SYNC_BATCH)

        for index in range(start, last):
            ballot, value = self.decisions[str(index)]
            entries.append([index, ballot, value])

        self.send(peer, "SYNC_REPLY", {
            "entries": entries,
            "end": end
        })

    def run(self, server):
        while self.running:
            now = time.monotonic()

            if not self.paused:
                self.check_timeout(now)

                if now >= self.next_sync:
                    self.request_sync()
                    self.next_sync = now + self.sync_interval

                self.send_due_messages(now)

            self.send_due_replies(now)

            try:
                connection, client_address = server.accept()

            except socket.timeout:
                continue

            self.read_connection(connection)

    def stop(self, signum, frame_info):
        self.running = False


def main(node):
    RUNTIME.mkdir(exist_ok=True)

    ready = RUNTIME / f"ready_{node}.txt"
    lock_path = RUNTIME / f"node_{node}.lock"

    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)

        ready.unlink(missing_ok=True)

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
            server.setsockopt(
                socket.SOL_SOCKET,
                socket.SO_REUSEADDR,
                1
            )

            server.bind(address(node))
            server.listen()
            server.settimeout(0.025)

            student = Student(node)

            signal.signal(signal.SIGTERM, student.stop)
            signal.signal(signal.SIGINT, student.stop)

            write_atomic(ready, f"{address(node)[1]}\n")

            try:
                student.run(server)

            finally:
                ready.unlink(missing_ok=True)

                for item in student.replies:
                    send_at, connection, reply = item
                    connection.close()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("Usage: python3 node.py NODE")

    node = int(sys.argv[1])

    if node not in NODES:
        sys.exit("Node must be between 1 and 5")

    main(node)


