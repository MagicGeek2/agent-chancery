"""Observe the installed 0.2.3 CLI without changing its persistence or response path."""

from importlib.metadata import version
import os
import sys
import time


def serve(trace_path, arguments):
    before = set(sys.modules)
    from chancery.api.source import SourceIdentity
    from chancery.cli import main

    original_start = SourceIdentity.start
    modules = []
    enqueued, published, updated = {}, {}, {}
    connection_id = None
    permission_ingress = []
    stack_path = os.environ.get("CHANCERY_BENCH_STACKS")
    stack_file = None
    if stack_path:
        import faulthandler
        import signal

        stack_file = open(stack_path, "wb", buffering=0)
        faulthandler.register(signal.SIGUSR1, file=stack_file, all_threads=True)

    def start(source):
        original_start(source)
        from chancery.api.audit import AuditLog
        from chancery.api.stdio import Server

        if stack_path:
            # This ingress timing adapter belongs to the separately installed historical wheel.
            if version("agent-chancery") != "0.2.3":
                raise RuntimeError("The v0.2.3 permission ingress probe requires the historical wheel")
            from chancery.tasks import controller as historical

            receive = historical.Controller._receive

            def observe_permission(controller, connection, raw, message, **kwargs):
                if message and message.get("method") == "session/request_permission":
                    permission_ingress.append({"connection_id": connection, "rpc_id": message["id"],
                                               "monotonic_ns": time.monotonic_ns()})
                return receive(controller, connection, raw, message, **kwargs)

            historical.Controller._receive = observe_permission

        handle, enqueue, publish, clear = Server._handle, AuditLog.enqueue, AuditLog._publish, AuditLog._clear_dirty

        def observe_handle(server, frame, started):
            nonlocal connection_id
            if not modules:
                connection_id = server.audit.connection_id
            # Take the module count before the tools/list frame can reach stdout.
            if not modules and frame and b'"method":"tools/list"' in frame:
                names = set(sys.modules)
                modules[:] = [len(names), len(names - before),
                              sum(name == "chancery" or name.startswith("chancery.") for name in names)]
            return handle(server, frame, started)

        def observe_enqueue(log, call):
            enqueued[call.rpc_id] = (call.started, time.monotonic_ns())
            return enqueue(log, call)

        def observe_publish(log, call):
            started = time.monotonic_ns()
            publish(log, call)
            published[call.rpc_id] = (started, time.monotonic_ns())

        def observe_clear(log, call, revision):
            updated[call.rpc_id] = time.monotonic_ns()
            return clear(log, call, revision)

        Server._handle, AuditLog.enqueue = observe_handle, observe_enqueue
        AuditLog._publish, AuditLog._clear_dirty = observe_publish, observe_clear

    SourceIdentity.start = start
    try:
        return main(arguments)
    finally:
        returned = time.monotonic_ns()
        import json

        with open(trace_path, "w", encoding="utf-8") as stream:
            json.dump({"modules": modules, "connection_id": connection_id, "serve_return_ns": returned,
                       "permission_ingress": permission_ingress,
                       "calls": [[rpc, *times, published.get(rpc), updated.get(rpc)]
                                 for rpc, times in enqueued.items()]}, stream, separators=(",", ":"))
        if stack_file is not None:
            faulthandler.unregister(signal.SIGUSR1)
            stack_file.close()


if __name__ == "__main__":
    raise SystemExit(serve(sys.argv[1], sys.argv[2:]))
