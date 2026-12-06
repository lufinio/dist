"""A trace-driven ping-pong example using blocking receives.

    python -m pip install simpy-ds
    python examples/blocking/trace_ping_pong.py
    
    
    python examples/blocking/trace_ping_pong.py \
        examples/traces/ping_pong.trace /tmp/ping-pong.trace
    
    
    python examples/blocking/trace_ping_pong.py \
        examples/traces/ping_pong.trace /tmp/ping-pong.trace \
        examples/traces/ping_pong_delays.network.trace
"""

from __future__ import annotations

import pathlib
import sys
from typing import Any

import simpy

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

from simpy_ds.blocking import Network, Process
# from adapters.blocking_on_events import Network, Process
from simpy_ds.schedule import load_delay_schedule
from simpy_ds.trace import OutputTrace, TraceOperation, load_trace_from_command_line


drop_rate=0.2
NB_NODES = 5
MAJ_NODES = (int) (NB_NODES/2)+1


class REGISTERProcess(Process):
    """A process that sends PINGs and replies to received PINGs with PONGs."""

    def __init__(
        self,
        pid: str,
        network: Network,
        output: OutputTrace,
    ) -> None:
        super().__init__(pid, network)
        self.output = output
        self.reg = "NULL"
        self.wsn = -1
        self.rqsn= -1




    def run(self):
        """Receive PINGs while leaving PONGs for local ping operations."""
        while True:
            message = yield self.recv(lambda message: message.tag == "REQUEST" )
            type,new_wsn,new_rqsn, value = message.payload
            if type == "WRITE":
                if (new_wsn > self.wsn):
                    self.wsn = new_wsn
                    self.reg = value
                self.output.record(self.pid, "WRITE reply", value)
                self.send(message.src, ("ACK_WRITE", self.wsn, self.rqsn,"NULL"),tag="ACK_WRITE")
            if type == "READ":
                self.output.record(self.pid, "READ reply", self.reg)
                self.send(message.src, ("ACK_READ",self.wsn, new_rqsn, self.reg), tag = "ACK_READ")





    def write(self, value: Any):
        self.wsn += 1

        self.reg = value
        self.broadcast(("WRITE", self.wsn, self.rqsn, value), tag="REQUEST")

        i=0
        while i < MAJ_NODES:
            message = yield self.recv(lambda message: message.tag == "ACK_WRITE")
            type, new_wsn, new_rqsn, value= message.payload
            print("message_received")
            #if (new_wsn == self.wsn):
            #    i+=1


        

            





    def read(self):
        self.rqsn += 1

        self.output.record(self.pid, "READ start", self.rqsn)
        self.broadcast(("READ",self.wsn, self.rqsn, "NULL"), tag="REQUEST")
        max_wsn= -1
        i=0
        while i < MAJ_NODES:
            message = yield self.recv(
                lambda message: (
                    message.tag == "ACK_READ"
                )
            )
            type,new_wsn, new_rqsn, value  = message.payload
            if (new_rqsn == self.rqsn):
                i+=1
                if new_wsn > max_wsn:
                    max_wsn= new_wsn 
                    max_value= value



        self.broadcast(("WRITE",new_wsn, new_rqsn, max_value), tag="REQUEST")

        
        i=0
        while i < MAJ_NODES:  
            message = yield self.recv(
                lambda message: (
                    message.tag == "ACK_WRITE"
                )
            )
            type, new_wsn, new_rqsn, value= message.payload
            if new_wsn == self.wsn:
                i+=1
        self.output.record(self.pid, "READ end", max_value)

        
    




def run_trace(
    env: simpy.Environment,
    processes: dict[str, REGISTERProcess],
    traces: dict[str, list[TraceOperation]],
    output: OutputTrace,
) -> None:
    """Run every PING invocation after its process's preceding operation ends."""

    def run_process(pid: str, trace: list[TraceOperation]):
        process = processes[pid]
        for delay, operation, value in trace:
            if operation == "READ":
                yield env.timeout(delay)
                output.record(pid, "READ START")
                yield env.process(process.read())
                output.record(pid, "READ END")
            if operation == "WRITE":
                yield env.timeout(delay)
                output.record(pid, "WRITE START", value)
                yield env.process(process.write(value))
                output.record(pid, "WRITE END")


    for pid, trace in traces.items():
        env.process(run_process(pid, trace))


def main() -> None:
    traces, output_path = load_trace_from_command_line(
            "blocking-atomic_output.trace",
            ROOT /"prog1"/"dist"/"trace1.trace",
        )

    env = simpy.Environment()
    schedule_path = sys.argv[3] if len(sys.argv) > 3 else None
    network = Network(env, delay=load_delay_schedule(schedule_path))
    output = OutputTrace(env)
    processes = {
        pid: REGISTERProcess(pid, network, output) for pid in traces
    }
    for process in processes.values():
        env.process(process.run())

    run_trace(env, processes, traces, output)
    env.run()
    output.write_to(output_path)


if __name__ == "__main__":
    main()
