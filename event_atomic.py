"""SWMR atomic register, SimPy-DS event-based interface.

    python event_atomic.py [operation.trace] [output.trace] [network.trace]
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from simpy_ds import Message
from simpy_ds.events import EventNetwork, EventProcess

from common import ACK_READ, ACK_WRITE, INITIAL_VALUE, READ, WRITE, main_events, majority


class RegisterProcess(EventProcess):
    """One replica of the register; it can also invoke read (and write, if it is the writer)."""

    def __init__(self, pid: str, network: EventNetwork, nb_proc: int) -> None:
        super().__init__(pid, network)
        self.majority = majority(nb_proc)
        self.wsn = 0
        self.rqsn = 0
        self.value = INITIAL_VALUE
        self.pending: dict[tuple, Callable[[], None]] = {}   #phase waiting for a majority of ACKs
        self.number_responses = 0
        self.max_wsn = -1
        self.max_value = INITIAL_VALUE

    def handle_message(self, message: Message) -> None:
        if message.tag == WRITE:
            request_id, wsn, value = message.payload
            if wsn > self.wsn:
                self.wsn = wsn
                self.value = value
            self.send(message.src, (request_id,), tag=ACK_WRITE)

        elif message.tag == READ:
            (request_id,) = message.payload
            self.send(message.src, (request_id, self.wsn, self.value), tag=ACK_READ)

        elif message.tag == ACK_WRITE:
            (request_id,) = message.payload
            if request_id not in self.pending:   #late ACK of a phase that already completed
                return
            self.number_responses += 1
            if self.number_responses >= self.majority:
                self.pending.pop(request_id)()

        elif message.tag == ACK_READ:
            request_id, wsn, value = message.payload
            if request_id not in self.pending:
                return
            self.number_responses += 1
            if wsn > self.max_wsn:
                self.max_wsn = wsn
                self.max_value = value
            if self.number_responses >= self.majority:
                on_complete = self.pending.pop(request_id)
                #write-back: the only difference from the regular register
                max_value = self.max_value
                wb_id = (self.pid, "WB", self.rqsn)
                self.number_responses = 0
                self.pending[wb_id] = lambda: on_complete(max_value)
                self.broadcast((wb_id, self.max_wsn, max_value), tag=WRITE, include_self=True)

    def write(self, value: Any, on_complete: Callable[[], None]) -> None:
        self.wsn += 1
        self.value = value    #its own WRITE fails the test wsn > self.wsn
        request_id = (self.pid, WRITE, self.wsn)
        self.number_responses = 0
        self.pending[request_id] = on_complete
        self.broadcast((request_id, self.wsn, value), tag=WRITE, include_self=True)

    def read(self, on_complete: Callable[[Any], None]) -> None:
        self.rqsn += 1
        request_id = (self.pid, READ, self.rqsn)
        self.number_responses = 0
        self.max_wsn = -1
        self.pending[request_id] = on_complete
        self.broadcast((request_id,), tag=READ, include_self=True)


if __name__ == "__main__":
    main_events(RegisterProcess, "event-atomic_output.trace")
