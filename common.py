"""Constants and helpers shared by the four SWMR register implementations."""

from __future__ import annotations

import pathlib
import sys
from typing import Any

import simpy

from simpy_ds.blocking import Network, Process
from simpy_ds.events import EventNetwork, EventProcess
from simpy_ds.schedule import load_delay_schedule
from simpy_ds.trace import OutputTrace, TraceOperation, load_trace_from_command_line


HERE = pathlib.Path(__file__).resolve().parent
DEFAULT_TRACE = HERE / "trace1.trace"

WRITE = "WRITE"
READ = "READ"
ACK_WRITE = "ACK_WRITE"
ACK_READ = "ACK_READ"
WRITER_ID = "p0"
INITIAL_VALUE = "NULL"


def majority(nb_proc: int) -> int:
    return nb_proc // 2 + 1


# ---------------------------------------------------------------- blocking


def wait_ack_write(process: Process, request_id: tuple, needed: int):
    """Wait for ACK_WRITE(request_id) from `needed` processes (late ACKs are ignored)."""
    number_responses = 0
    while number_responses < needed:
        message = yield process.recv(lambda m: m.tag == ACK_WRITE)
        if message.payload[0] == request_id:
            number_responses += 1


def run_trace_blocking(
    env: simpy.Environment,
    processes: dict[str, Any],
    traces: dict[str, list[TraceOperation]],
    output: OutputTrace,
) -> None:
    """Invoke each operation `delay` after the previous local operation completes."""

    def run_process(pid: str, trace: list[TraceOperation]):
        process = processes[pid]
        for delay, operation, value in trace:
            yield env.timeout(delay)
            if operation == READ:
                output.record(pid, "READ invocation")
                result = yield env.process(process.read())
                output.record(pid, "READ end", result)
            elif operation == WRITE:
                output.record(pid, "WRITE invocation", value)
                if pid == WRITER_ID:    #single writer: a write invoked by another process does nothing
                    yield env.process(process.write(value))
                output.record(pid, "WRITE end")
            else:
                raise ValueError(f"unknown operation {operation!r} in the trace of {pid}")

    for pid, trace in traces.items():
        env.process(run_process(pid, trace))


def main_blocking(process_class: type[Process], default_output: str) -> None:
    """Command line: [operation.trace] [output.trace] [network.trace]."""
    traces, output_path = load_trace_from_command_line(HERE / default_output, DEFAULT_TRACE)

    env = simpy.Environment()
    schedule_path = sys.argv[3] if len(sys.argv) > 3 else None
    network = Network(env, delay=load_delay_schedule(schedule_path))
    output = OutputTrace(env)
    processes = {
        pid: process_class(pid, network, len(traces)) for pid in traces
    }
    for process in processes.values():
        env.process(process.run())

    run_trace_blocking(env, processes, traces, output)
    env.run()
    output.write_to(output_path)


# ------------------------------------------------------------------ events


def run_trace_events(
    env: simpy.Environment,
    processes: dict[str, Any],
    traces: dict[str, list[TraceOperation]],
    output: OutputTrace,
) -> None:
    """Invoke each operation `delay` after the previous local operation completes."""

    def schedule_action(pid: str, trace: list[TraceOperation], index: int) -> None:
        if index == len(trace):
            return
        delay, operation, value = trace[index]
        timer = env.timeout(delay)
        if operation == READ:
            timer.callbacks.append(lambda _event: invoke_read(pid, trace, index))
        elif operation == WRITE:
            timer.callbacks.append(lambda _event: invoke_write(pid, trace, index, value))
        else:
            raise ValueError(f"unknown operation {operation!r} in the trace of {pid}")

    def invoke_read(pid: str, trace: list[TraceOperation], index: int) -> None:
        output.record(pid, "READ invocation")

        def complete_read(value: Any) -> None:
            output.record(pid, "READ end", value)
            schedule_action(pid, trace, index + 1)

        processes[pid].read(complete_read)

    def invoke_write(pid: str, trace: list[TraceOperation], index: int, value: str) -> None:
        output.record(pid, "WRITE invocation", value)

        def complete_write() -> None:
            output.record(pid, "WRITE end")
            schedule_action(pid, trace, index + 1)

        if pid != WRITER_ID:    #single writer: a write invoked by another process does nothing
            complete_write()
            return
        processes[pid].write(value, complete_write)

    for pid, trace in traces.items():
        schedule_action(pid, trace, 0)


def main_events(process_class: type[EventProcess], default_output: str) -> None:
    """Command line: [operation.trace] [output.trace] [network.trace]."""
    traces, output_path = load_trace_from_command_line(HERE / default_output, DEFAULT_TRACE)

    env = simpy.Environment()
    schedule_path = sys.argv[3] if len(sys.argv) > 3 else None
    network = EventNetwork(env, delay=load_delay_schedule(schedule_path))
    output = OutputTrace(env)
    processes = {
        pid: process_class(pid, network, len(traces)) for pid in traces
    }

    run_trace_events(env, processes, traces, output)
    env.run()
    output.write_to(output_path)
