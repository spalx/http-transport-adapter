import { after, afterEach, before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import http, { createServer, type Server } from 'node:http';
import { connect, createServer as createNetServer, type AddressInfo } from 'node:net';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import Transport from 'winston-transport';
import { httpLogger } from '@spalx/common-loggers-pkg';
import { CorrelatedMessage, transportService, type ActionContext } from '@spalx/transport-pkg';
import { HTTPTransportAdapter } from '../dist/index.js';

const ACTION = 'reports.getCharges';
const CORRELATION_ID = 'correlation-1';
const MARKER = 'response-body-marker';
const MAX_BODY_BYTES = 32 * 1024 * 1024;

class CapturingTransport extends Transport {
  lines: string[] = [];

  log(info: { message: unknown }, next: () => void): void {
    this.lines.push(String(info.message));
    next();
  }
}

const capture = new CapturingTransport();

// Without these, a rejection escaping the adapter ends the whole test run instead of failing one case.
const escapedErrors: unknown[] = [];
const recordEscapedError = (err: unknown): void => { escapedErrors.push(err); };

before(() => {
  // The http logger writes to logs/ under the working directory.
  process.chdir(mkdtempSync(join(tmpdir(), 'http-transport-adapter-')));
  httpLogger.add(capture);
  process.on('unhandledRejection', recordEscapedError);
  process.on('uncaughtException', recordEscapedError);
});

after(() => {
  process.off('unhandledRejection', recordEscapedError);
  process.off('uncaughtException', recordEscapedError);
  httpLogger.close();
});

async function waitForLine(prefix: string): Promise<string> {
  const deadline = Date.now() + 1000;
  let line: string | undefined;
  while (!(line = capture.lines.find(l => l.startsWith(prefix))) && Date.now() < deadline) {
    await new Promise(resolve => setTimeout(resolve, 10));
  }
  assert.ok(line, `no "${prefix}" line was logged`);

  return line;
}

describe('HTTPTransportAdapter response logging', () => {
  let server: Server;
  let port: number;
  let reply = '';

  before(async () => {
    server = createServer((req, res) => {
      req.resume();
      req.on('end', () => {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(reply);
      });
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
    port = (server.address() as AddressInfo).port;
  });

  after(async () => {
    await new Promise<void>(resolve => server.close(() => resolve()));
  });

  async function sendAndGetResponseLine(): Promise<string> {
    capture.lines = [];
    const adapter = new HTTPTransportAdapter();
    const req = CorrelatedMessage.create(CORRELATION_ID, ACTION, 'http', { query: 'all' });

    await adapter.send(req, { host: '127.0.0.1', port });

    return waitForLine('Response received');
  }

  function expectedLine(): string {
    return `Response received: POST http://127.0.0.1:${port}/http-transport ${ACTION} ${CORRELATION_ID} (${Buffer.byteLength(reply)} bytes)`;
  }

  it('logs a reply by its method, URL, action, correlation id and size, not its body', async () => {
    reply = JSON.stringify(CorrelatedMessage.create(CORRELATION_ID, ACTION, 'http', { charges: [MARKER] }));

    const line = await sendAndGetResponseLine();

    assert.equal(line, expectedLine());
    assert.ok(capture.lines.every(l => !l.includes(MARKER)));
  });

  it('logs an error reply the same way', async () => {
    reply = JSON.stringify(CorrelatedMessage.create(CORRELATION_ID, ACTION, 'http', undefined, new Error(MARKER)));

    const line = await sendAndGetResponseLine();

    assert.equal(line, expectedLine());
    assert.ok(capture.lines.every(l => !l.includes(MARKER)));
  });
});

describe('HTTPTransportAdapter endpoint', () => {
  const ECHO_ACTION = 'test.echo';
  const CIRCULAR_ACTION = 'test.circular';
  const CONTEXT_ACTION = 'test.context';
  let contexts: (ActionContext | undefined)[] = [];
  let adapter: InstanceType<typeof HTTPTransportAdapter>;
  let port: number;

  interface Answer {
    status: number;
    body: string;
  }

  before(async () => {
    port = await new Promise<number>(resolve => {
      const probe = createNetServer();
      probe.listen(0, '127.0.0.1', () => {
        const { port: free } = probe.address() as AddressInfo;
        probe.close(() => resolve(free));
      });
    });

    transportService.setActionHandler(ECHO_ACTION, async req => ({
      text: (req.data as { text: string }).text,
      length: (req.data as { text: string }).text.length,
    }));
    transportService.setActionHandler(CIRCULAR_ACTION, async () => {
      const reply: Record<string, unknown> = {};
      reply.self = reply;
      return reply;
    });
    transportService.setActionHandler(CONTEXT_ACTION, async (_req, context) => {
      contexts.push(context);
      return {};
    });
    adapter = new HTTPTransportAdapter(port);
    await adapter.init();
  });

  after(async () => {
    await adapter.shutdown();
  });

  afterEach(() => {
    capture.lines = [];
    assert.deepEqual(escapedErrors.splice(0), [], 'an error escaped the adapter');
  });

  function request(method: string, path: string, write: (req: http.ClientRequest) => void, headers: http.OutgoingHttpHeaders = {}): Promise<Answer> {
    return new Promise((resolve, reject) => {
      const req = http.request({ host: '127.0.0.1', port, method, path, headers, agent: false }, res => {
        let body = '';
        res.setEncoding('utf8');
        res.on('data', chunk => { body += chunk; });
        res.on('end', () => resolve({ status: res.statusCode ?? 0, body }));
      });
      req.setTimeout(2000, () => {
        req.destroy();
        reject(new Error(`no answer to ${method} ${path} within 2s`));
      });
      req.on('error', reject);
      write(req);
    });
  }

  function send(method: string, path: string, body: string | Buffer = ''): Promise<Answer> {
    return request(method, path, req => req.end(body), { 'Content-Length': Buffer.byteLength(body) });
  }

  function message(text: string): string {
    return JSON.stringify(CorrelatedMessage.create(CORRELATION_ID, ECHO_ACTION, 'http', { text }));
  }

  async function assertEchoWorks(): Promise<void> {
    const answer = await send('POST', '/http-transport', message('still here'));
    assert.equal(answer.status, 200);
    assert.equal(JSON.parse(answer.body).data.text, 'still here');
  }

  it('hands the handler no caller when it has no signing options, whatever the message says', async () => {
    contexts = [];
    const message = { ...CorrelatedMessage.create(CORRELATION_ID, CONTEXT_ACTION, 'http', { caller: 'gateway' }), caller: 'gateway' };

    const answer = await send('POST', '/http-transport', JSON.stringify(message));

    assert.equal(answer.status, 200);
    assert.deepEqual(contexts, [{ caller: undefined }]);
  });

  it('answers 400 to a body that is not JSON and keeps answering', async () => {
    const answer = await send('POST', '/http-transport', '{');

    assert.equal(answer.status, 400);
    assert.ok(JSON.parse(answer.body).error);
    await assertEchoWorks();
  });

  it('answers 400 to every bad body when they keep coming', async () => {
    for (let i = 0; i < 20; i++) {
      assert.equal((await send('POST', '/http-transport', '{')).status, 400);
    }
    await assertEchoWorks();
  });

  it('answers 400 to JSON that is not a message', async () => {
    assert.equal((await send('POST', '/http-transport', 'null')).status, 400);
    assert.equal((await send('POST', '/http-transport', '"x"')).status, 400);
  });

  it('logs a bad body as rejected, without the body', async () => {
    const body = `{"${MARKER}"`;
    await send('POST', '/http-transport', body);

    assert.equal(await waitForLine('Request rejected'), `Request rejected: POST /http-transport 400 (${Buffer.byteLength(body)} bytes)`);
    assert.ok(capture.lines.every(l => !l.includes(MARKER)));
  });

  it('answers 413 at once to a declared size over the limit', async () => {
    const answer = await request('POST', '/http-transport', req => req.flushHeaders(), {
      'Content-Length': MAX_BODY_BYTES + 1,
    });

    assert.equal(answer.status, 413);
    assert.ok(JSON.parse(answer.body).error);
    assert.equal(await waitForLine('Request rejected'), 'Request rejected: POST /http-transport 413 (0 bytes)');
    await assertEchoWorks();
  });

  it('answers 413 to a streamed body that grows past the limit, and stops reading it', async () => {
    const chunk = Buffer.alloc(1024 * 1024, 'a');
    const totalToSend = 2 * MAX_BODY_BYTES;
    let written = 0;

    const outcome = await new Promise<{ status?: number; error?: string }>(resolve => {
      const req = http.request({ host: '127.0.0.1', port, method: 'POST', path: '/http-transport', agent: false }, res => {
        res.resume();
        resolve({ status: res.statusCode });
      });
      req.on('error', err => resolve({ error: (err as NodeJS.ErrnoException).code }));
      req.setTimeout(5000, () => { req.destroy(); resolve({ error: 'timeout' }); });

      const pump = (): void => {
        while (written < totalToSend && !req.destroyed) {
          written += chunk.length;
          if (!req.write(chunk)) {
            req.once('drain', pump);
            return;
          }
        }
        if (!req.destroyed) {
          req.end();
        }
      };
      pump();
    });

    assert.ok(outcome.status === 413 || outcome.error === 'ECONNRESET' || outcome.error === 'EPIPE', `got ${JSON.stringify(outcome)}`);
    assert.ok(written < totalToSend, `the whole ${written}-byte body was taken`);
    assert.match(await waitForLine('Request rejected'), /^Request rejected: POST \/http-transport 413 \(\d+ bytes\)$/);
    await assertEchoWorks();
  });

  it('handles a message of exactly the limit', async () => {
    const empty = message('');
    const text = 'a'.repeat(MAX_BODY_BYTES - Buffer.byteLength(empty));
    const body = message(text);
    assert.equal(Buffer.byteLength(body), MAX_BODY_BYTES);

    const answer = await send('POST', '/http-transport', body);

    assert.equal(answer.status, 200);
    assert.equal(JSON.parse(answer.body).data.length, text.length);
  });

  it('answers 404 to another path, without logging its query', async () => {
    const answer = await send('POST', `/other?${MARKER}=1`);

    assert.equal(answer.status, 404);
    assert.ok(JSON.parse(answer.body).error);
    assert.equal(await waitForLine('Request rejected'), 'Request rejected: POST /other 404 (0 bytes)');
    assert.ok(capture.lines.every(l => !l.includes(MARKER)));
  });

  it('answers 404 to another method', async () => {
    const answer = await send('GET', '/http-transport');

    assert.equal(answer.status, 404);
    assert.equal(await waitForLine('Request rejected'), 'Request rejected: GET /http-transport 404 (0 bytes)');
  });

  it('drops the connection when the reply fails after it has started, and keeps answering', async () => {
    const body = JSON.stringify(CorrelatedMessage.create(CORRELATION_ID, CIRCULAR_ACTION, 'http', {}));

    await assert.rejects(send('POST', '/http-transport', body), /socket hang up|ECONNRESET/);

    assert.match(await waitForLine('Request failed'), /^Request failed: POST \/http-transport \S/);
    await assertEchoWorks();
  });

  it('keeps answering when a client drops in the middle of its body', async () => {
    const socket = connect(port, '127.0.0.1');
    await new Promise<void>(resolve => socket.once('connect', () => resolve()));
    socket.write('POST /http-transport HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1000\r\n\r\n{"id":');
    await new Promise(resolve => setTimeout(resolve, 50));
    socket.destroy();

    assert.match(await waitForLine('Request failed'), /^Request failed: POST \/http-transport \S/);
    await assertEchoWorks();
  });

  it('keeps Hebrew text intact when a character is split across chunks', async () => {
    const text = 'שלום עולם';
    const body = Buffer.from(message(text));
    const split = body.indexOf(Buffer.from('ש')) + 1;

    const answer = await request('POST', '/http-transport', req => {
      req.write(body.subarray(0, split));
      setTimeout(() => req.end(body.subarray(split)), 50);
    }, { 'Content-Length': body.length });

    assert.equal(answer.status, 200);
    assert.equal(JSON.parse(answer.body).data.text, text);
  });
});
