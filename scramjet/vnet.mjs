// Optional VNET transport over a Wisp server, enabled with ?scramjet or ?wisp=wss://host/path/
// It speaks the same request/response protocol as relay.py's POST /vnet, so the game needs no changes.
// The Wisp client is the one built into libcurl.js (libcurl_full.mjs, LGPL v3).

export const DEFAULT_WISP = 'wss://gn-math2.woodvilleweather.com/wisp/';
const POLL_MS = 35, IDLE_MS = 60000, CONNECT_MS = 15000, MAX_OUTPUT = 4 << 20;

export function createVnetBridge(WispConnection, wispUrl) {
  const sessions = new Map();
  let connecting = null;

  function connect() {
    connecting ||= new Promise((resolve, reject) => {
      const connection = new WispConnection(wispUrl);
      const drop = message => {
        clearTimeout(timer);
        if (connecting === mine) connecting = null;
        reject(new TypeError(message));
      };
      const timer = setTimeout(() => { drop('Wisp connection timed out'); connection.ws.close(); }, CONNECT_MS);
      connection.addEventListener('open', () => { clearTimeout(timer); resolve(connection); });
      connection.addEventListener('error', () => drop('Wisp connection failed: ' + wispUrl));
      connection.addEventListener('close', () => drop('Wisp connection closed: ' + wispUrl));
    });
    const mine = connecting;
    return mine;
  }

  function end(session) {
    session.eof = true;
    session.wake?.();
  }

  async function open(session, host, protocol, port) {
    const connection = await connect();
    // relay.py answers DNS sent to 127.0.0.1 itself; a Wisp server cannot, so use a public resolver.
    const target = port === 53 && host === '127.0.0.1' ? '1.1.1.1' : host;
    const stream = connection.create_stream(target, port, protocol);
    stream.addEventListener('message', event => {
      let data = event.data;
      if (protocol === 'udp') {
        // The game reads each datagram behind a 2-byte big-endian length.
        const framed = new Uint8Array(data.length + 2);
        framed[0] = data.length >> 8; framed[1] = data.length & 255; framed.set(data, 2);
        data = framed;
      }
      session.output.push(data);
      session.size += data.length;
      if (session.size > MAX_OUTPUT) { stream.close(); end(session); }
      session.wake?.();
    });
    stream.addEventListener('close', event => { session.failed = event.code !== 0x02; end(session); });
    session.stream = stream;
  }

  function send(session, protocol, data) {
    if (protocol !== 'udp') {
      if (data.length) session.stream.send(data);
      return;
    }
    let pending = new Uint8Array(session.pending.length + data.length);
    pending.set(session.pending); pending.set(data, session.pending.length);
    while (pending.length >= 2) {
      const size = (pending[0] << 8) | pending[1];
      if (pending.length < size + 2) break;
      session.stream.send(pending.slice(2, size + 2));
      pending = pending.slice(size + 2);
    }
    session.pending = pending;
  }

  function prune(now) {
    for (const [key, session] of sessions) {
      if (now - session.touched <= IDLE_MS) continue;
      if (!session.eof) session.stream?.close();
      sessions.delete(key);
    }
  }

  const reply = (body, status) => new Response(body, { status, headers: { 'Content-Type': 'application/octet-stream' } });

  return async function vnetFetch(input, init = {}) {
    init.signal?.throwIfAborted();
    const headers = new Headers(init.headers);
    const destination = headers.get('X-Vnet-Host') || '';
    const port = Number(headers.get('X-Vnet-Port'));
    const match = /^([^#]+)#raw\.(tcp|udp)\.(\d+)\.\d+$/.exec(destination);
    if (!match || Number(match[3]) !== port || !(port > 0 && port <= 65535)) return reply('A raw Geode networking session is required', 400);
    const [, host, protocol] = match;
    const data = new Uint8Array(await new Response(init.body).arrayBuffer());
    const now = Date.now();
    prune(now);

    let session = sessions.get(destination);
    if (!session) {
      if (!data.length) return reply(data, 200);
      session = { output: [], size: 0, pending: new Uint8Array(), eof: false, failed: false, touched: now };
      sessions.set(destination, session);
      session.ready = open(session, host, protocol, port);
    }
    session.touched = now;
    try {
      await session.ready;
    } catch (error) {
      sessions.delete(destination);
      throw error;
    }
    if (!session.eof) send(session, protocol, data);
    if (!session.eof && !session.output.length) {
      await new Promise(resolve => {
        const done = () => { clearTimeout(timer); resolve(); };
        const timer = setTimeout(done, POLL_MS);
        session.wake = done;
      });
    }

    if (!session.output.length && session.eof) return reply(session.failed ? 'Wisp stream failed' : 'Session closed', session.failed ? 502 : 410);
    const output = new Uint8Array(session.size);
    let offset = 0;
    for (const chunk of session.output) { output.set(chunk, offset); offset += chunk.length; }
    session.output = []; session.size = 0;
    return reply(output, 200);
  };
}
