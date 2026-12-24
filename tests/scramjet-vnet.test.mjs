import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createVnetBridge } from '../scramjet/vnet.mjs';

function fakeWisp({ fail = false } = {}) {
  const streams = [];
  class Connection extends EventTarget {
    constructor() {
      super();
      this.ws = { close() {} };
      queueMicrotask(() => this.dispatchEvent(new Event(fail ? 'error' : 'open')));
    }
    create_stream(host, port, type) {
      const stream = Object.assign(new EventTarget(), { host, port, type, sent: [], close() {} });
      stream.send = data => stream.sent.push([...data]);
      stream.receive = bytes => stream.dispatchEvent(new MessageEvent('message', { data: new Uint8Array(bytes) }));
      stream.end = code => stream.dispatchEvent(Object.assign(new Event('close'), { code }));
      streams.push(stream);
      return stream;
    }
  }
  return { Connection, streams };
}

const post = (send, host, port, bytes) => send('vnet', {
  method: 'POST',
  headers: { 'X-Vnet-Host': host, 'X-Vnet-Port': String(port) },
  body: new Uint8Array(bytes),
});
const bytesOf = async response => [...new Uint8Array(await response.arrayBuffer())];

test('carries a TCP session and reports its close', async () => {
  const { Connection, streams } = fakeWisp();
  const send = createVnetBridge(Connection, 'wss://wisp.test/');
  const id = 'www.boomlings.com#raw.tcp.443.1';
  assert.deepEqual(await bytesOf(await post(send, id, 443, [1, 2])), []);
  streams[0].receive([9, 8]);
  assert.deepEqual(await bytesOf(await post(send, id, 443, [])), [9, 8]);
  assert.equal(streams.length, 1);
  assert.deepEqual(streams[0].sent, [[1, 2]]);
  streams[0].end(0x02);
  assert.equal((await post(send, id, 443, [])).status, 410);
});

test('frames UDP datagrams by length in both directions', async () => {
  const { Connection, streams } = fakeWisp();
  const send = createVnetBridge(Connection, 'wss://wisp.test/');
  const id = '203.0.113.5#raw.udp.4201.2';
  await post(send, id, 4201, [0, 2, 5]);
  await post(send, id, 4201, [6, 0, 1, 7]);
  assert.deepEqual(streams[0].sent, [[5, 6], [7]]);
  streams[0].receive([4, 4, 4]);
  assert.deepEqual(await bytesOf(await post(send, id, 4201, [])), [0, 3, 4, 4, 4]);
});

test('sends loopback DNS to a public resolver', async () => {
  const { Connection, streams } = fakeWisp();
  await post(createVnetBridge(Connection, 'wss://wisp.test/'), '127.0.0.1#raw.tcp.53.3', 53, [0, 0]);
  assert.equal(streams[0].host, '1.1.1.1');
});

test('rejects malformed sessions and surfaces connection failure', async () => {
  const send = createVnetBridge(fakeWisp({ fail: true }).Connection, 'wss://wisp.test/');
  assert.equal((await post(send, 'example.com', 443, [1])).status, 400);
  await assert.rejects(post(send, 'example.com#raw.tcp.443.4', 443, [1]), /Wisp connection failed/);
});
