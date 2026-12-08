"""SWMR atomic register, SimPy-DS blocking interface.

    python blocking_atomic_reg.py [operation.trace] [output.trace] [network.trace]
"""

from __future__ import annotations

from typing import Any

from simpy_ds.blocking import Network, Process

from common import (
    ACK_READ, ACK_WRITE, INITIAL_VALUE, READ, WRITE, main_blocking, majority, wait_ack_write,
)


class RegisterProcess(Process):
    """One replica of the register; it can also invoke read (and write, if it is the writer)."""

    def __init__(self, pid: str, network: Network, nb_proc: int) -> None:
        super().__init__(pid, network)
        self.majority = majority(nb_proc)
        self.wsn = 0
        self.rqsn = 0
        self.value = INITIAL_VALUE

    def run(self):
        """Server side: answer WRITE and READ messages from other processes."""
        while True:
            message = yield self.recv(lambda m: m.tag in (WRITE, READ))
            if message.tag == WRITE:
                request_id, wsn, value = message.payload
                if wsn > self.wsn:
                    self.wsn = wsn
                    self.value = value
                self.send(message.src, (request_id,), tag=ACK_WRITE)
            elif message.tag == READ:
                (request_id,) = message.payload
                self.send(message.src, (request_id, self.wsn, self.value), tag=ACK_READ)

    def write(self, value: Any):
        self.wsn += 1
        self.value = value    #its own WRITE fails the test wsn > self.wsn
        request_id = (self.pid, WRITE, self.wsn)
        self.broadcast((request_id, self.wsn, value), tag=WRITE, include_self=True)
        yield from wait_ack_write(self, request_id, self.majority)

    def read(self):
        self.rqsn += 1
        request_id = (self.pid, READ, self.rqsn)
        self.broadcast((request_id,), tag=READ, include_self=True)
        number_responses = 0
        max_wsn = -1
        max_value = INITIAL_VALUE
        while number_responses < self.majority:
            message = yield self.recv(lambda m: m.tag == ACK_READ)
            ack_id, wsn, value = message.payload
            if ack_id == request_id:
                number_responses += 1
                if wsn > max_wsn:
                    max_wsn = wsn
                    max_value = value

        #write-back: the only difference from the regular register
        wb_id = (self.pid, "WB", self.rqsn)
        self.broadcast((wb_id, max_wsn, max_value), tag=WRITE, include_self=True)
        yield from wait_ack_write(self, wb_id, self.majority)

        return max_value


if __name__ == "__main__":
    main_blocking(RegisterProcess, "blocking-atomic_output.trace")
