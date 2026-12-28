// Keep transport framing separate from the pinned bridge's SQL queue. The
// upstream socket bridge currently leaves PostgreSQL Terminate half-open.
class ProtocolFrameScanner {
    constructor({ startup = false, onHeader, onComplete, onInvalid }) {
        this.startup = startup;
        this.onHeader = onHeader;
        this.onComplete = onComplete;
        this.onInvalid = onInvalid;
        this.header = Buffer.alloc(5);
        this.filled = 0;
        this.remaining = 0;
        this.kind = 0;
        this.done = false;
    }

    feed(bytes) {
        let offset = 0;
        while (offset < bytes.length && !this.done) {
            offset = this.remaining > 0
                ? this.consumeBody(bytes, offset)
                : this.consumeHeader(bytes, offset);
        }
    }

    consumeBody(bytes, offset) {
        const count = Math.min(this.remaining, bytes.length - offset);
        this.remaining -= count;
        if (this.remaining === 0) this.onComplete(this.kind);
        return offset + count;
    }

    consumeHeader(bytes, offset) {
        const wasStartup = this.startup;
        const size = this.headerSize();
        const count = Math.min(size - this.filled, bytes.length - offset);
        bytes.copy(this.header, this.filled, offset, offset + count);
        this.filled += count;
        if (this.filled < size) return offset + count;

        const length = this.header.readUInt32BE(this.lengthOffset());
        this.kind = this.header[0];
        this.filled = 0;
        if (length < this.minimumLength()) {
            this.done = true;
            this.onInvalid();
            return offset + count;
        }
        this.remaining = length - 4;
        // An eight-byte SSL/GSS request does not finish startup.
        if (wasStartup) this.startup = length === 8;
        this.onHeader(this.kind, wasStartup);
        if (this.remaining === 0) this.onComplete(this.kind);
        return offset + count;
    }

    headerSize() { return this.startup ? 4 : 5; }
    lengthOffset() { return this.startup ? 0 : 1; }
    minimumLength() { return this.startup ? 8 : 4; }
}

function isSslRefusal(bytes, requests) {
    if (!requests.startup) return false;
    if (bytes.length !== 1) return false;
    return bytes[0] === 78;
}

function adaptTerminateSocket(socket) {
    let pendingReady = 0;
    let terminationRequested = false;
    let isClosing = false;

    function closeAfterReplies() {
        if (!terminationRequested) return;
        if (pendingReady !== 0) return;
        if (isClosing) return;
        isClosing = true;
        // end() flushes pending writes; destroy() releases the read side
        // even if asyncpg cannot advance its loop to finish closing.
        socket.end(() => socket.destroy());
    }

    const requests = new ProtocolFrameScanner({
        startup: true,
        onHeader(kind, wasStartup) {
            if (wasStartup) return;
            if (kind === 81) pendingReady += 1;
            if (kind === 83) pendingReady += 1;
        },
        onComplete(kind) {
            if (kind === 88) {
                terminationRequested = true;
                requests.done = true;
                closeAfterReplies();
            }
        },
        onInvalid() {
            socket.removeAllListeners('data');
            socket.destroy();
        },
    });
    const replies = new ProtocolFrameScanner({
        onHeader() {},
        onComplete(kind) {
            if (kind === 90) {
                pendingReady = Math.max(0, pendingReady - 1);
                closeAfterReplies();
            }
        },
        onInvalid() { socket.destroy(); },
    });

    const originalWrite = socket.write;
    socket.write = function (chunk, ...args) {
        const result = originalWrite.call(this, chunk, ...args);
        const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
        // SSL refusal is a single unframed byte before startup.
        if (!isSslRefusal(bytes, requests)) {
            replies.feed(bytes);
        }
        return result;
    };
    socket.on('data', (chunk) => requests.feed(chunk));
}

function installTerminateAdapter(bridge) {
    // The server field is private in TypeScript but public at runtime.
    // Fail startup if a future pinned version changes this contract.
    if (!bridge.server || typeof bridge.server.on !== 'function') {
        throw new Error('PGlite socket server shape changed');
    }
    bridge.server.on('connection', adaptTerminateSocket);
}
