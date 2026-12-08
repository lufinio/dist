"""A trace-driven ping-pong example using message handlers.

    python -m pip install simpy-ds
    python examples/events/trace_ping_pong.py
    python examples/events/trace_ping_pong.py \
        examples/traces/ping_pong.trace /tmp/ping-pong.trace
    python examples/events/trace_ping_pong.py \
        examples/traces/ping_pong.trace /tmp/ping-pong.trace \
        examples/traces/ping_pong_delays.network.trace
"""

from __future__ import annotations

from collections.abc import Callable
import pathlib
import sys
from typing import Any

import simpy

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

from simpy_ds import Message
from simpy_ds.events import EventNetwork, EventProcess
# from adapters.events_on_blocking import EventNetwork, EventProcess
from simpy_ds.schedule import load_delay_schedule
from simpy_ds.trace import OutputTrace, TraceOperation, load_trace_from_command_line


WRITE = "WRITE"
READ = "READ"
RESPONDER_ID = "p1"
WRITER_ID = "p0"
ACK_WRITE = "ACK_WRITE"
ACK_READ = "ACK_READ"
NUMBER_PROC = 4
MAJ_PROC = (int) (NUMBER_PROC/2) +1



class RequestProcess(EventProcess):
    """A process that sends PINGs and replies to received PINGs with PONGs."""

    def __init__(
        self,
        pid: str,
        network: EventNetwork,
        output: OutputTrace,
    ) -> None:
        super().__init__(pid, network)
        self.output = output
        self.wsn = 0
        self.rqsn = 0
        self.value = "NULL"
        self.number_responses=0
        self.pending_write: dict[tuple[str, int], Callable[[], None]] = {}
        self.pending_count: dict[tuple[str, int], Callable[[], None]] = {}
        self.pending_read: dict[tuple[str, int], Callable[[], None]] = {}
        self.max_wsn = -1
        self.max_value = "NULL"



    def handle_message(self, message: Message) -> None:
        if message.tag == WRITE:
            request_id, wsn, rqsn, value  = message.payload
            self.output.record(self.pid, "WRITE reply", value)
            if wsn >= self.wsn:
                self.wsn = wsn
                self.value = value
            self.send(message.src, (request_id,wsn, rqsn, value), tag=ACK_WRITE)
        elif message.tag == READ:
            request_id, wsn, rqsn, value = message.payload
            self.output.record(self.pid, "READ reply", value)
            self.send(message.src, (request_id, self.wsn, rqsn, self.value), tag = ACK_READ)



        elif message.tag == ACK_WRITE:
            request_id, wsn, rqsn, value = message.payload
            self.output.record(self.pid, "thing write", value)
            
            if request_id not in self.pending_write:   #ack d'une requete deja terminee
                return
            self.number_responses +=1
            print(self.number_responses)

            if self.number_responses >= MAJ_PROC:
                on_complete = self.pending_write.pop(request_id)
                on_complete()




        elif message.tag == ACK_READ:
            request_id, wsn, rqsn, value = message.payload
            self.output.record(self.pid, "thing read", value)
                    
            if request_id not in self.pending_read:    #ack d'une requete deja terminee
                return
            self.number_responses +=1
            if wsn > self.max_wsn:
                self.max_wsn = wsn
                self.max_value = value
            if self.number_responses >= MAJ_PROC:
                on_complete = self.pending_read.pop(request_id)
                max_value = self.max_value
                self.number_responses=0
                wb_id = (self.pid, "WB", rqsn)
                self.pending_write[wb_id] = lambda: on_complete(max_value)
                self.broadcast((wb_id, self.max_wsn, rqsn, max_value), tag=WRITE, include_self=True)





    def write(self, value: Any, on_complete: Callable[[], None]) -> None:
        self.wsn += 1
        self.value = value
        self.number_responses=0 #nombre de processus qui ont repondus
        request_id = (self.pid, self.wsn)
        self.pending_write[request_id] = on_complete
        self.broadcast((request_id, self.wsn, self.rqsn,value), tag=WRITE, include_self=True)


    def read(self, on_complete: Callable[[], None]) -> None:
            self.rqsn += 1
            self.number_responses=0
            self.max_wsn = -1
            request_id = (self.pid, self.rqsn)
            self.pending_read[request_id] = on_complete
            self.broadcast((request_id,self.wsn, self.rqsn ,self.value), tag=READ, include_self=True)



















def run_trace(
    env: simpy.Environment,
    processes: dict[str, RequestProcess],
    traces: dict[str, list[TraceOperation]],
    output: OutputTrace,
) -> None:
    """Schedule each PING after the preceding local PING completes."""

    def schedule_action(pid: str, trace: list[TraceOperation], index: int) -> None:
        if index == len(trace):
            return
        delay, operation, value = trace[index]
        timer = env.timeout(delay)
        if operation == READ:
            timer.callbacks.append(
                lambda _event: invoke_read(pid, trace, index, value)
            )
        elif operation == WRITE:
            timer.callbacks.append(
                lambda _event: invoke_write(pid, trace, index, value)
            )            

    def invoke_read(
        pid: str,
        trace: list[TraceOperation],
        index: int,
        value: str,
    ) -> None:
        output.record(pid, "READ invocation", value)

        def complete_read(read_value) -> None:
            output.record(pid, "READ end", read_value)
            schedule_action(pid, trace, index + 1)

        processes[pid].read(complete_read)


    def invoke_write(
            pid: str,
            trace: list[TraceOperation],
            index: int,
            value: str,
        ) -> None:
            output.record(pid, "WRITE invocation", value)
    
            def complete_write() -> None:
                output.record(pid, "WRITE end")
                schedule_action(pid, trace, index + 1)
    
            if pid != WRITER_ID:    #un seul writer : le write d'un autre processus ne fait rien
                complete_write()
                return
            processes[pid].write(value, complete_write)

    for pid, trace in traces.items():
        schedule_action(pid, trace, 0)


def main() -> None:
    traces, output_path = load_trace_from_command_line(
        "event-atomic_output.trace",
        ROOT /"simpy-ds"/"src"/"trace1.trace",
    )
    
    env = simpy.Environment()
    schedule_path = sys.argv[3] if len(sys.argv) > 3 else None
    network = EventNetwork(env, delay=load_delay_schedule(schedule_path))
    output = OutputTrace(env)
    processes = {
        pid: RequestProcess(pid, network, output) for pid in traces
    }

    run_trace(env, processes, traces, output)
    env.run()
    output.write_to(output_path)


if __name__ == "__main__":
    main()







"""













from __future__ import annotations

from collections.abc import Callable
import pathlib
import sys
from typing import Any

import simpy

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

from simpy_ds import Message
from simpy_ds.events import EventNetwork, EventProcess
# from adapters.events_on_blocking import EventNetwork, EventProcess
from simpy_ds.schedule import load_delay_schedule
from simpy_ds.trace import OutputTrace, TraceOperation, load_trace_from_command_line


PING = "PING"
PONG = "PONG"
RESPONDER_ID = "p1"


class PingPongProcess(EventProcess):
    A process that sends PINGs and replies to received PINGs with PONGs.

    def __init__(
        self,
        pid: str,
        network: EventNetwork,
        output: OutputTrace,
    ) -> None:
        super().__init__(pid, network)
        self.output = output
        self.next_ping_number = 0
        self.pending: dict[tuple[str, int], Callable[[], None]] = {}

    def handle_message(self, message: Message) -> None:
        if message.tag == PING:
            request_id, value = message.payload
            self.output.record(self.pid, "PONG reply", value)
            self.send(message.src, (request_id, value), tag=PONG)
        elif message.tag == PONG:
            request_id, _value = message.payload
            on_complete = self.pending.pop(request_id, None)
            if on_complete is not None:
                on_complete()

    def ping(self, value: Any, on_complete: Callable[[], None]) -> None:
        self.next_ping_number += 1
        request_id = (self.pid, self.next_ping_number)
        self.pending[request_id] = on_complete
        self.send(RESPONDER_ID, (request_id, value), tag=PING)


def run_trace(
    env: simpy.Environment,
    processes: dict[str, PingPongProcess],
    traces: dict[str, list[TraceOperation]],
    output: OutputTrace,
) -> None:



    def schedule_ping(pid: str, trace: list[TraceOperation], index: int) -> None:
        if index == len(trace):
            return
        delay, operation, value = trace[index]
        if operation != PING or value is None:
            raise ValueError("ping-pong traces contain only PING operations with values")
        timer = env.timeout(delay)
        timer.callbacks.append(
            lambda _event: invoke_ping(pid, trace, index, value)
        )

    def invoke_ping(
        pid: str,
        trace: list[TraceOperation],
        index: int,
        value: str,
    ) -> None:
        output.record(pid, "PING invocation", value)

        def complete() -> None:
            output.record(pid, "PING end")
            schedule_ping(pid, trace, index + 1)

        processes[pid].ping(value, complete)

    for pid, trace in traces.items():
        schedule_ping(pid, trace, 0)


def main() -> None:
    traces, output_path = load_trace_from_command_line(
        "ping-pong-events-output.trace",
        ROOT / "examples" / "traces" / "ping_pong.trace",
    )
    if RESPONDER_ID not in traces:
        raise ValueError(f"trace has no ping-pong responder section: {RESPONDER_ID!r}")

    env = simpy.Environment()
    schedule_path = sys.argv[3] if len(sys.argv) > 3 else None
    network = EventNetwork(env, delay=load_delay_schedule(schedule_path))
    output = OutputTrace(env)
    processes = {
        pid: PingPongProcess(pid, network, output) for pid in traces
    }

    run_trace(env, processes, traces, output)
    env.run()
    output.write_to(output_path)


if __name__ == "__main__":
    main()
"""
