"""Acknowledge a completed run on its own replication session once the managed target has stored it.

YugabyteDB saves a replication slot's per-tablet checkpoints (``system.cdc_state``) only when a session acknowledges
a change it streamed itself, sends another read to the tablet afterwards, and at least
``cdc_state_checkpoint_update_interval_ms`` (15 s by default) has passed since that tablet last saved. Acknowledging
at the start of the next run never meets these conditions for tablets that rarely change, such as the master
``sys.catalog`` tablet, so their WAL ages out and the slot breaks. See ``FINAL_FEEDBACK.md``.
"""

import copy
import json
import math
import os
import stat
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from select import select
from typing import Any

import psycopg2
import singer
from psycopg2 import extensions
from psycopg2.extensions import connection
from psycopg2.extras import ReplicationCursor

import tap_yugabyte.db as yb_db

LOGGER = singer.get_logger('tap_yugabyte')
FINAL_FEEDBACK_ENV = 'PIPELINEWISE_YUGABYTE_FINAL_FEEDBACK'
FINAL_FEEDBACK_TIMEOUT_SECONDS = 600
# Longer than YugabyteDB's default cdc_state_checkpoint_update_interval_ms (15 s), so at least one read after the
# acknowledgement saves every tablet's checkpoint before the session closes.
DEFAULT_CHECKPOINT_HOLD_SECONDS = 20.0
POLL_INTERVAL_SECONDS = 0.1
STATUS_INTERVAL_SECONDS = 10
HOLD_STATUS_INTERVAL_SECONDS = 2
# The next transaction's HybridTime can equal a COMMIT LSN (commit HT + 1), so a feedback or START_REPLICATION position
# at or one below it can skip that transaction; two below replays one acknowledged transaction instead.
SLOT_FEEDBACK_LSN_OFFSET = 2
# FastSync creates HYBRID_TIME slots that report this position until a session confirms one.
UNCONFIRMED_SLOT_LSN = '0/2'


class FinalFeedbackError(RuntimeError):
    """The final checkpoint could not be confirmed to YugabyteDB."""


def slot_lsn(acknowledged_lsn: int) -> int:
    """Return the slot position that confirms only transactions committed before the target-acknowledged LSN."""
    return max(acknowledged_lsn - SLOT_FEEDBACK_LSN_OFFSET, 0)


def lsn_text(lsn: int) -> str:
    """Format an integer LSN as PostgreSQL's ``HI/LO`` text."""
    return f'{lsn >> 32:X}/{lsn & 0xFFFFFFFF:X}'


def minimum_acknowledged_lsn(state: dict, logical_streams: list[dict]) -> int:
    """Return the oldest valid target-acknowledged LSN across logical streams."""
    acknowledged_lsns = [singer.get_bookmark(state, stream['tap_stream_id'], 'lsn') for stream in logical_streams]
    if not acknowledged_lsns or any(
            isinstance(lsn, bool) or not isinstance(lsn, int) or lsn < 0 for lsn in acknowledged_lsns):
        raise ValueError('State does not contain a valid LSN for every logical stream')
    return min(acknowledged_lsns)


def read_target_acknowledged_lsn(state_file: str, logical_streams: list[dict], previous_safe_lsn: int) -> int:
    """Read persisted target state without accepting missing, malformed or regressing checkpoints."""
    try:
        with open(state_file, encoding='utf-8') as state_handle:
            target_state = json.load(state_handle)
        return max(previous_safe_lsn, minimum_acknowledged_lsn(target_state, logical_streams))
    except (AttributeError, KeyError, OSError, TypeError, UnicodeError, ValueError):
        LOGGER.debug('Unable to read a valid target acknowledgement')
        return previous_safe_lsn


def slot_has_confirmed_position(conn_info: dict[str, Any], slot_name: str) -> bool:
    """Return whether the slot has confirmed any position; YugabyteDB ignores feedback on a slot that has not."""
    try:
        conn = yb_db.open_connection(conn_info)
        try:
            with conn.cursor() as cur:
                cur.execute('SELECT confirmed_flush_lsn > %s::pg_lsn FROM pg_replication_slots WHERE slot_name = %s',
                            (UNCONFIRMED_SLOT_LSN, slot_name))
                row = cur.fetchone()
        finally:
            # A psycopg2 connection's context manager ends the transaction but leaves the connection open.
            conn.close()
    except psycopg2.Error as exc:
        LOGGER.warning('Unable to read the confirmed position of replication slot %s: %s', slot_name,
                       type(exc).__name__)
        return False
    return row is not None and row[0] is True


def parse_hold_seconds(value: Any) -> float:
    """Validate the configured post-acknowledgement hold; ``None`` selects the default."""
    if value is None:
        return DEFAULT_CHECKPOINT_HOLD_SECONDS
    if isinstance(value, bool):
        raise ValueError('final_feedback_hold_seconds must be a number of seconds, not a boolean')
    try:
        seconds = float(value)
    except (TypeError, ValueError):
        raise ValueError('final_feedback_hold_seconds must be a number of seconds') from None
    if not math.isfinite(seconds) or seconds < 0:
        raise ValueError('final_feedback_hold_seconds must be a finite number of seconds, 0 or more')
    return seconds


def seal_singer_output() -> None:
    """Deliver real pipe EOF while preserving stderr and the live replication session."""
    try:
        output_fd = sys.stdout.fileno()
        is_pipe = output_fd == 1 and stat.S_ISFIFO(os.fstat(output_fd).st_mode)
    except (AttributeError, OSError, ValueError):
        is_pipe = False
    if not is_pipe:
        raise FinalFeedbackError('Managed final feedback requires Singer stdout on OS pipe descriptor 1')
    sys.stdout.flush()
    # Closing a Python wrapper alone may leave fd 1 open. Replacing it releases
    # the OS pipe writer, so buffered transforms and the target can finish.
    with open(os.devnull, 'wb') as sink:
        os.dup2(sink.fileno(), output_fd)


@dataclass
class PendingFeedback:
    """Ownership of one session stopped at its boundary after emitting its final committed state."""

    connection: connection
    cursor: ReplicationCursor
    conn_info: dict[str, Any]
    logical_streams: list[dict]
    safe_lsn: int
    slot_name: str
    feedback_sent: bool = False
    confirmed: bool = False
    metadata_connection: connection | None = None
    last_status_sent_at: float = 0.0


class FinalFeedbackCoordinator:
    """Seal Singer output, acknowledge the target-stored checkpoint, and hold the session so tablets save it."""

    def __init__(self, state_file: str, timeout_seconds: float = FINAL_FEEDBACK_TIMEOUT_SECONDS,
                 hold_seconds: float = DEFAULT_CHECKPOINT_HOLD_SECONDS) -> None:
        if not state_file:
            raise FinalFeedbackError('Managed final feedback requires a target state file')
        self.state_file = state_file
        self.timeout_seconds = timeout_seconds
        self.hold_seconds = hold_seconds
        self.sessions: list[PendingFeedback] = []
        self.finished = False

    @classmethod
    def from_environment(cls, state_file: str | None,
                         hold_seconds: float = DEFAULT_CHECKPOINT_HOLD_SECONDS) -> 'FinalFeedbackCoordinator | None':
        """Enable only the managed core's explicit opt-in, preserving standalone behaviour."""
        if os.environ.get(FINAL_FEEDBACK_ENV) != '1':
            return None
        return cls(state_file, hold_seconds=hold_seconds)

    def retain(self, conn: connection, cur: ReplicationCursor, conn_info: dict[str, Any],
               logical_streams: list[dict], safe_lsn: int, slot_name: str) -> None:
        """Take ownership after the final committed boundary STATE has been emitted."""
        if self.finished:
            raise FinalFeedbackError('Cannot retain a replication session after terminal output')
        self.sessions.append(PendingFeedback(conn, cur, copy.deepcopy(conn_info),
                                             copy.deepcopy(logical_streams), safe_lsn, slot_name))

    @staticmethod
    def _remaining_seconds(deadline: float) -> float:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise FinalFeedbackError('Timed out waiting for durable target state and YugabyteDB final feedback')
        return remaining

    @classmethod
    def _wait_for_metadata(cls, conn: connection, deadline: float) -> None:
        """Bound libpq connection/query socket waits, including an unresponsive network."""
        while True:
            remaining = cls._remaining_seconds(deadline)
            poll_state = conn.poll()
            if poll_state == extensions.POLL_OK:
                return
            if poll_state not in (extensions.POLL_READ, extensions.POLL_WRITE):
                raise FinalFeedbackError('Unexpected YugabyteDB metadata connection poll state')
            readers = [conn] if poll_state == extensions.POLL_READ else []
            writers = [conn] if poll_state == extensions.POLL_WRITE else []
            try:
                select(readers, writers, [], remaining)
            except InterruptedError:
                pass

    @contextmanager
    def _metadata_deadline(self, deadline: float) -> Iterator[None]:
        """Scope psycopg's process-global wait callback to ordinary metadata I/O only."""
        previous_callback = extensions.get_wait_callback()
        extensions.set_wait_callback(lambda conn: self._wait_for_metadata(conn, deadline))
        try:
            yield
        finally:
            extensions.set_wait_callback(previous_callback)

    def _confirm_receipt(self, session: PendingFeedback, deadline: float) -> bool:
        """Read the slot watermark; never advance or alter a slot through SQL."""
        with self._metadata_deadline(deadline):
            return self._read_slot_confirmation(session, deadline)

    def _read_slot_confirmation(self, session: PendingFeedback, deadline: float) -> bool:
        """Connect and read under the deadline callback; do not drive replication here."""
        if session.metadata_connection is None:
            # libpq treats a connect timeout below two seconds as two seconds.
            remaining = self._remaining_seconds(deadline)
            if remaining < 2:
                return False
            session.metadata_connection = yb_db.open_connection(
                session.conn_info, connect_timeout=min(30, math.floor(remaining)))
            session.metadata_connection.autocommit = True
        remaining_ms = max(1, math.floor(self._remaining_seconds(deadline) * 1000))
        with session.metadata_connection.cursor() as metadata_cursor:
            metadata_cursor.execute('SET statement_timeout = %s', (remaining_ms,))
            metadata_cursor.execute(
                'SELECT confirmed_flush_lsn >= %s::pg_lsn FROM pg_replication_slots WHERE slot_name = %s',
                (lsn_text(slot_lsn(session.safe_lsn)), session.slot_name))
            row = metadata_cursor.fetchone()
        self._remaining_seconds(deadline)
        if row is None:
            raise FinalFeedbackError('Replication slot is missing during final feedback confirmation')
        return row[0] is True

    def _advance(self, session: PendingFeedback, deadline: float) -> None:
        self._remaining_seconds(deadline)
        if not session.feedback_sent:
            acknowledged_lsn = read_target_acknowledged_lsn(self.state_file, session.logical_streams, -1)
            self._remaining_seconds(deadline)
            if acknowledged_lsn < session.safe_lsn:
                self._send_status_if_due(session, STATUS_INTERVAL_SECONDS)
                return
            feedback_lsn = slot_lsn(session.safe_lsn)
            LOGGER.info('Confirming final write up to %s, flush to %s (slot %s, target acknowledged %s)',
                        lsn_text(feedback_lsn), lsn_text(feedback_lsn), session.slot_name, session.safe_lsn)
            session.cursor.send_feedback(write_lsn=feedback_lsn, flush_lsn=feedback_lsn, reply=True, force=True)
            session.feedback_sent = True
        # Never consume more WAL after the boundary. This bounds wasted decoding while the target flushes and
        # avoids psycopg2 keepalive logic promoting flush_lsn to wal_end after the final explicit acknowledgement.
        session.confirmed = self._confirm_receipt(session, deadline)
        if session.confirmed:
            LOGGER.info('Confirmed final YugabyteDB feedback at %s (slot %s)',
                        lsn_text(slot_lsn(session.safe_lsn)), session.slot_name)

    @staticmethod
    def _send_status_if_due(session: PendingFeedback, interval_seconds: float) -> None:
        now = time.monotonic()
        if now - session.last_status_sent_at >= interval_seconds:
            # Defaults of zero preserve psycopg2's already confirmed write/flush positions.
            session.cursor.send_feedback(force=True)
            session.last_status_sent_at = now

    def _hold_for_checkpoint_persistence(self) -> None:
        """Keep confirmed sessions open so the server's next tablet reads save the acknowledged checkpoints.

        The server keeps reading tablets while the session is open, without the tap consuming more WAL; each read
        carries the new checkpoint, and a tablet saves it once its save interval has passed. A failure here loses
        only this run's checkpoint advance: the acknowledgement is already confirmed and the next run retries.
        """
        if self.hold_seconds <= 0:
            return
        hold_until = time.monotonic() + self.hold_seconds
        try:
            while (remaining := hold_until - time.monotonic()) > 0:
                for session in self.sessions:
                    self._send_status_if_due(session, HOLD_STATUS_INTERVAL_SECONDS)
                try:
                    select([], [], [], min(remaining, HOLD_STATUS_INTERVAL_SECONDS))
                except InterruptedError:
                    pass
        except (psycopg2.Error, OSError):
            LOGGER.warning('Replication session closed while waiting for YugabyteDB to save per-tablet checkpoints. '
                           'The acknowledgement is confirmed; the next run advances the checkpoints.')
            return
        for session in self.sessions:
            LOGGER.info('Held replication session for %s s after the final acknowledgement so YugabyteDB saves '
                        'per-tablet checkpoints (slot %s)', f'{self.hold_seconds:g}', session.slot_name)

    def finish(self) -> None:
        """Emit EOF once, wait for target state, confirm feedback, hold for checkpoint saves, and close."""
        if self.finished:
            return
        self.finished = True
        try:
            if not self.sessions:
                return
            seal_singer_output()
            started_at = time.monotonic()
            deadline = started_at + self.timeout_seconds
            for session in self.sessions:
                session.last_status_sent_at = started_at
            while pending := [session for session in self.sessions if not session.confirmed]:
                for session in pending:
                    self._advance(session, deadline)
                if all(session.confirmed for session in pending):
                    break
                wait_seconds = min(POLL_INTERVAL_SECONDS, self._remaining_seconds(deadline))
                try:
                    select([], [], [], wait_seconds)
                except InterruptedError:
                    pass
            self._hold_for_checkpoint_persistence()
        except (psycopg2.Error, OSError, ValueError):
            raise FinalFeedbackError('Connection failed while confirming YugabyteDB final feedback') from None
        finally:
            self.close()

    def close(self) -> None:
        """Release every retained resource even after cancellation or another close failure."""
        sessions, self.sessions = self.sessions, []
        for session in sessions:
            for resource in (session.cursor, session.connection, session.metadata_connection):
                if resource is not None:
                    try:
                        resource.close()
                    except (psycopg2.Error, OSError):
                        LOGGER.warning('Unable to close a final-feedback YugabyteDB resource')
