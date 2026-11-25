"""Run two local connections in one process, retaining the open native requests."""

from functools import partial
import os
import sys

from peer import Peer, ScriptError, main, rpc_id


class ReconnectingPeer(Peer):
    def __init__(self, *args, requests, resumed=False, **kwargs):
        super().__init__(*args, **kwargs)
        self.requests = requests
        self.resumed = resumed

    def send(self, step, *, response_id=None):
        message = step["send"]
        if "method" in message and "id" in message:
            native_id = rpc_id(message["id"])
            key = type(native_id), native_id
            if self.resumed:
                previous = self.requests.get(key)
                if previous != message:
                    raise ScriptError("replayed callback must match an open request from the original connection")
                step = {**step, "send": previous}
            else:
                self.requests[key] = message
        elif message.get("method") == "serverRequest/resolved":
            native_id = rpc_id(message["params"]["requestId"])
            key = type(native_id), native_id
            if key not in self.requests:
                raise ScriptError("resolution has no matching open callback")
            del self.requests[key]
        super().send(step, response_id=response_id)


def run():
    read_fd = int(os.environ["CHANCERY_PEER_RECONNECT_READ_FD"])
    write_fd = int(os.environ["CHANCERY_PEER_RECONNECT_WRITE_FD"])
    requests = {}
    status = main("codex", peer_factory=partial(ReconnectingPeer, requests=requests))
    if status:
        return status
    # Change the client's pipes without replacing the process or its open requests.
    os.dup2(read_fd, 0)
    os.dup2(write_fd, 1)
    os.close(read_fd)
    os.close(write_fd)
    status = main("codex", peer_factory=partial(ReconnectingPeer, requests=requests, resumed=True))
    if status == 0 and requests:
        print("reconnected peer still has unresolved callbacks", file=sys.stderr)
        return 1
    return status


if __name__ == "__main__":
    raise SystemExit(run())
