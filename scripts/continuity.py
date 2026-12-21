#!/usr/bin/env python3
"""Optional socket owners for WSSMux. Requires Python 3.11+. See docs/CONTINUITY.md."""
import argparse
import asyncio as aio
from contextlib import suppress
import ipaddress
import itertools
import secrets
import ssl
import struct
import sys

CHUNK, WINDOW = 32768, 16
HEADER = struct.Struct("!BQQI")  # kind, sequence number, cumulative next wanted, size
PULSE, DATA, DONE = range(3)
NEW = bytes(32)
MAGIC = b"WSC1"
IO_ERRORS = (OSError, EOFError, TimeoutError, ValueError)


async def race(*jobs):
    """All child tasks belong to the caller, including on cancellation."""
    tasks = [aio.create_task(job) for job in jobs]
    try:
        done, _ = await aio.wait(tasks, return_when=aio.FIRST_COMPLETED)
        for task in done:
            task.result()
    finally:
        for task in tasks:
            task.cancel()
        await aio.gather(*tasks, return_exceptions=True)


class Session:
    """Local sockets and sequencing outlive every individual TLS lane."""
    def __init__(self, grace):
        self.grace = grace
        self.offline = aio.get_running_loop().time()
        self.lanes = []
        self.pending = {}  # seq -> (immutable payload, lane or None)
        self.incoming = {}
        self.sent = self.received = self.acked = 0
        self.fin_sent = self.fin_received = False
        self.credit = aio.Event()
        self.readable = aio.Event()
        self.token = NEW
        self.busy = set()
        self.started = aio.Event()
        self.finished = aio.Event()

    def notify(self):
        for event in self.lanes:
            event.set()

    def assign(self):
        if not self.lanes:
            return
        loads = dict.fromkeys(self.lanes, 0)
        for _, owner in self.pending.values():
            if owner in loads:
                loads[owner] += 1
        for seq, (data, owner) in self.pending.items():
            if owner is None:
                owner = min(loads, key=loads.get)
                loads[owner] += 1
                self.pending[seq] = data, owner
                owner.set()

    async def source(self, reader):
        while not self.fin_sent:
            while len(self.pending) >= WINDOW:
                self.credit.clear()
                await self.credit.wait()
            data = await reader.read(CHUNK)
            self.pending[self.sent] = data, None
            self.sent += 1
            self.fin_sent = not data
            self.assign()
        await self.finished.wait()

    async def sink(self, writer):
        while not self.fin_received:
            while self.received not in self.incoming:
                self.readable.clear()
                await self.readable.wait()
            data = self.incoming[self.received]
            if data:
                writer.write(data)
            else:
                writer.write_eof()
            await writer.drain()
            del self.incoming[self.received]
            self.received += 1
            self.fin_received = not data
            self.notify()
        await self.finished.wait()

    def complete(self):
        return self.fin_sent and self.fin_received and self.acked == self.sent

    async def receive(self, reader, peer_done, sent_done):
        while True:
            async with aio.timeout(8):
                kind, seq, ack, size = HEADER.unpack(await reader.readexactly(HEADER.size))
                if kind not in (DATA, PULSE, DONE) or size > CHUNK or (kind != DATA and size):
                    raise ValueError("invalid frame")
                payload = await reader.readexactly(size)
            if ack > self.sent:
                raise ValueError("invalid acknowledgement")
            if ack > self.acked:
                for i in range(self.acked, ack):
                    del self.pending[i]
                self.acked = ack
                self.credit.set()
                if self.complete():
                    self.notify()
            if kind == DONE:
                peer_done.set()
                if sent_done.is_set():
                    self.finished.set()
                    return
                self.notify()
            elif kind == DATA:
                if seq >= self.received + WINDOW:
                    raise ValueError("invalid replay window")
                if seq >= self.received:
                    self.incoming.setdefault(seq, payload)
                    self.readable.set()
                else:
                    self.notify()

    async def send(self, writer, event, peer_done, sent_done):
        # A single writer per lane. Its cursor resets on replacement.
        sent = set()
        while True:
            event.clear()
            sent.intersection_update(self.pending)
            frames = 0
            for seq, (data, owner) in self.pending.items():
                if owner is event and seq not in sent:
                    writer.write(HEADER.pack(DATA, seq, self.received, len(data)) + data)
                    sent.add(seq)
                    frames += 1
            done = self.complete()
            if not frames:
                writer.write(HEADER.pack(DONE if done else PULSE, 0, self.received, 0))
            await aio.wait_for(writer.drain(), 8)
            if done:
                sent_done.set()
            if done and peer_done.is_set():
                self.finished.set()
                return
            with suppress(TimeoutError):
                await aio.wait_for(event.wait(), 2)

    async def attach(self, reader, writer):
        if len(self.lanes) >= 2 or self.finished.is_set():
            return
        event, peer_done, sent_done = aio.Event(), aio.Event(), aio.Event()
        self.lanes.append(event)
        self.assign()
        try:
            await race(self.receive(reader, peer_done, sent_done),
                       self.send(writer, event, peer_done, sent_done),
                       self.finished.wait())
        finally:
            self.lanes.remove(event)
            for seq, (data, owner) in self.pending.items():
                if owner is event:
                    self.pending[seq] = data, None
            self.assign()
            if not self.lanes:
                self.offline = aio.get_running_loop().time()

    async def expiry(self):
        while not self.finished.is_set():
            if not self.lanes and aio.get_running_loop().time() - self.offline >= self.grace:
                return
            await aio.sleep(.25)

    async def relay(self, reader, writer):
        try:
            await race(self.source(reader), self.sink(writer), self.expiry(), self.finished.wait())
        finally:
            self.finished.set()
            writer.close()


class Anchor:
    def __init__(self, args):
        self.args = args
        self.sessions = {}
        self.tasks = set()

    async def own(self, key, session):
        try:
            await aio.wait_for(session.started.wait(), 6)
            pair = await aio.wait_for(aio.open_connection(*self.args.target), 5)
            await session.relay(*pair)
        except IO_ERRORS:
            pass
        finally:
            session.finished.set()
            self.sessions.pop(key, None)

    async def accept(self, reader, writer):
        try:
            async with aio.timeout(5):
                if await reader.readexactly(4) != MAGIC:
                    return
                token = await reader.readexactly(32)
                peer = writer.get_extra_info("ssl_object").getpeercert(binary_form=True)
                if token == NEW:
                    if len(self.sessions) >= self.args.limit:
                        return
                    token = secrets.token_bytes(32)
                    key = peer, token
                    session = self.sessions[key] = Session(self.args.grace)
                    task = aio.create_task(self.own(key, session))
                    self.tasks.add(task)
                    task.add_done_callback(self.tasks.discard)
                else:
                    session = self.sessions.get((peer, token))
                    if session is None:
                        return  # Never replay an expired stream to a new backend.
                writer.write(MAGIC + token)
                await writer.drain()
                if await reader.readexactly(1) != b"+":
                    return
                session.started.set()
            await session.attach(reader, writer)
        except IO_ERRORS:
            pass
        finally:
            writer.close()


class Gateway:
    def __init__(self, args, context):
        self.args, self.context = args, context
        self.turn = itertools.count()
        self.active = 0

    async def connect(self, session, start, index, routes):
        if index:
            await session.started.wait()
        attempt, delay = 0, .2
        while not session.finished.is_set():
            # Reserve distinct routes for concurrent lanes of this session.
            for delta in range(len(routes)):
                route = routes[(start + index + attempt + delta) % len(routes)]
                if route not in session.busy:
                    break
            session.busy.add(route)
            writer = None
            try:
                async with aio.timeout(5):
                    reader, writer = await aio.open_connection(
                        *route, ssl=self.context, server_hostname=self.args.name,
                        ssl_shutdown_timeout=2)
                    writer.write(MAGIC + session.token)
                    await writer.drain()
                    if await reader.readexactly(4) != MAGIC:
                        raise ValueError("unexpected bridge protocol")
                    token = await reader.readexactly(32)
                    if token == NEW or session.token not in (NEW, token):
                        raise ValueError("invalid session")
                    session.token = token
                    writer.write(b"+")
                    await writer.drain()
                    session.started.set()
                delay = .2
                await session.attach(reader, writer)
            except IO_ERRORS:
                pass
            finally:
                session.busy.remove(route)
                if writer:
                    writer.close()
            attempt += 1
            await aio.sleep(delay)
            delay = min(delay * 2, 2)

    async def accept(self, reader, writer):
        if self.active >= self.args.limit:
            writer.close()
            return
        self.active += 1
        session = Session(self.args.grace)
        start = next(self.turn)
        try:
            await race(session.relay(reader, writer),
                       *(self.connect(session, start, i, self.args.route)
                         for i in range(self.args.lanes)))
        except IO_ERRORS:
            pass
        finally:
            self.active -= 1
            writer.close()


def address(value):
    host, _, port = value.rpartition(":")
    host = str(ipaddress.ip_address(host.strip("[]")))
    if not 1 <= int(port) <= 65535:
        raise ValueError("invalid port")
    return host, int(port)


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("role", choices=["gateway", "anchor"])
    parser.add_argument("--listen", required=True, type=address)
    parser.add_argument("--route", action="append", type=address)
    parser.add_argument("--target", type=address)
    parser.add_argument("--name")
    parser.add_argument("--lanes", type=int, choices=[1, 2], default=1)
    parser.add_argument("--limit", type=int, default=256)
    parser.add_argument("--grace", type=int, default=30)
    for flag in ("ca", "cert", "key"):
        parser.add_argument("--" + flag, required=True)
    args = parser.parse_args()
    server = args.role == "anchor"
    if not 1 <= args.grace <= 600 or not 1 <= args.limit <= 65535:
        parser.error("grace must be 1..600 and limit must be 1..65535")
    if server:
        if not args.target or args.route or args.name or args.lanes != 1:
            parser.error("anchor requires a fixed --target and no gateway settings")
    elif (args.target or not args.name or not args.route or len(set(args.route)) != len(args.route)
          or not args.lanes <= len(args.route) <= 32):
        parser.error("gateway requires --name and 1..32 distinct routes, at least one per lane")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER if server else ssl.PROTOCOL_TLS_CLIENT)
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.verify_mode = ssl.CERT_REQUIRED
    context.load_verify_locations(args.ca)
    context.load_cert_chain(args.cert, args.key)
    if server:
        service = Anchor(args)
        options = dict(ssl=context, ssl_handshake_timeout=5, ssl_shutdown_timeout=2)
    else:
        service = Gateway(args, context)
        options = {}
    listener = await aio.start_server(service.accept, *args.listen, **options)
    print("ready", args.role, flush=True)
    async with listener:
        await listener.serve_forever()


if __name__ == "__main__":
    try:
        aio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
