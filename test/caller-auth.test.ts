import { after, afterEach, before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { createServer as createNetServer, type AddressInfo } from 'node:net';
import { execFileSync } from 'node:child_process';
import { generateKeyPairSync, sign, type KeyObject } from 'node:crypto';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import Transport from 'winston-transport';
import { httpLogger } from '@spalx/common-loggers-pkg';
import { BaseError } from '@spalx/rest-pkg';
import { CorrelatedMessage, transportService, type ActionContext } from '@spalx/transport-pkg';
import { HTTPTransportAdapter as PublishedHTTPTransportAdapter } from 'http-transport-adapter-1.1.0';
import { HTTPTransportAdapter } from '../dist/index.js';

const CHARGE = 'things.charge';
const REGISTER = 'things.register';
const WHO_AM_I = 'things.whoAmI';
const MARKER = 'request-body-marker';

class CapturingTransport extends Transport {
  lines: string[] = [];

  log(info: { message: unknown }, next: () => void): void {
    this.lines.push(String(info.message));
    next();
  }
}

const capture = new CapturingTransport();
const escapedErrors: unknown[] = [];
const recordEscapedError = (err: unknown): void => { escapedErrors.push(err); };

interface Pair {
  privateKey: KeyObject;
  privateText: string;
  publicText: string;
}

function makePair(): Pair {
  const { privateKey, publicKey } = generateKeyPairSync('ed25519');
  return {
    privateKey,
    privateText: privateKey.export({ format: 'der', type: 'pkcs8' }).toString('base64'),
    publicText: publicKey.export({ format: 'der', type: 'spki' }).subarray(12).toString('base64'),
  };
}

const gateway = makePair();
const gatewayNext = makePair();
const billing = makePair();
const kafka = makePair();
const stranger = makePair();
const receiverSelf = makePair();

const TRUSTED = [
  `gateway:${gateway.publicText}`,
  `gateway:${gatewayNext.publicText}`,
  `billing:${billing.publicText}`,
  `kafka:${kafka.publicText}`,
].join(',');

async function freePort(): Promise<number> {
  return new Promise(resolve => {
    const probe = createNetServer();
    probe.listen(0, '127.0.0.1', () => {
      const { port } = probe.address() as AddressInfo;
      probe.close(() => resolve(port));
    });
  });
}

async function waitForLine(prefix: string): Promise<string> {
  const deadline = Date.now() + 1000;
  let line: string | undefined;
  while (!(line = capture.lines.find(l => l.startsWith(prefix))) && Date.now() < deadline) {
    await new Promise(resolve => setTimeout(resolve, 10));
  }
  assert.ok(line, `no "${prefix}" line was logged`);

  return line;
}

before(() => {
  process.chdir(mkdtempSync(join(tmpdir(), 'http-transport-adapter-auth-')));
  httpLogger.add(capture);
  process.on('unhandledRejection', recordEscapedError);
  process.on('uncaughtException', recordEscapedError);
});

after(() => {
  process.off('unhandledRejection', recordEscapedError);
  process.off('uncaughtException', recordEscapedError);
  httpLogger.close();
});

describe('HTTPTransportAdapter signing options', () => {
  it('refuses a private key that is not an Ed25519 key, without printing it', () => {
    const { privateKey } = generateKeyPairSync('ec', { namedCurve: 'prime256v1' });
    const ecText = privateKey.export({ format: 'der', type: 'pkcs8' }).toString('base64');

    for (const bad of [ecText, 'not-base64!', '']) {
      assert.throws(
        () => new HTTPTransportAdapter(0, { serviceName: 'gateway', privateKey: bad }),
        (err: Error) => /private key/.test(err.message) && (!bad || !err.message.includes(bad)),
      );
    }
  });

  it('refuses a service name that is not a plain lowercase name', () => {
    assert.throws(() => new HTTPTransportAdapter(0, { serviceName: 'Gate Way', privateKey: gateway.privateText }), /service name/);
  });

  it('refuses a malformed trusted key entry by its position, without printing it', () => {
    const bad = `gateway:${gateway.publicText},billing=${billing.publicText}`;

    assert.throws(
      () => new HTTPTransportAdapter(0, { serviceName: 'receiver', privateKey: receiverSelf.privateText, trustedKeys: bad }),
      (err: Error) => /trusted key entry 2/.test(err.message) && !err.message.includes(billing.publicText),
    );
    assert.throws(
      () => new HTTPTransportAdapter(0, { serviceName: 'receiver', privateKey: receiverSelf.privateText, trustedKeys: 'gateway:AAAA' }),
      /trusted key entry 1/,
    );
  });
});

describe('HTTPTransportAdapter startup with signing', () => {
  afterEach(() => {
    for (const action of Object.keys(transportService.getActionHandlers())) {
      transportService.setActionHandler(action, async () => ({}), ['gateway']);
    }
  });

  it('refuses to start when an action has no callers, naming it', async () => {
    transportService.setActionHandler('things.open', async () => ({}));
    const adapter = new HTTPTransportAdapter(await freePort(), {
      serviceName: 'receiver', privateKey: receiverSelf.privateText, trustedKeys: TRUSTED,
    });

    await assert.rejects(adapter.init(), /things\.open/);
  });

  it('refuses to start receiving without trusted keys', async () => {
    transportService.setActionHandler('things.closed', async () => ({}), ['gateway']);
    const adapter = new HTTPTransportAdapter(await freePort(), { serviceName: 'receiver', privateKey: receiverSelf.privateText });

    await assert.rejects(adapter.init(), /trusted keys/);
  });
});

describe('HTTPTransportAdapter caller authentication', () => {
  let receiver: InstanceType<typeof HTTPTransportAdapter>;
  let port: number;
  let charges = 0;
  let registrations: string[] = [];
  let contexts: (ActionContext | undefined)[] = [];

  before(async () => {
    port = await freePort();
    transportService.setActionHandler(CHARGE, async () => {
      charges++;
      return { charged: true };
    }, ['gateway']);
    transportService.setActionHandler(REGISTER, async req => {
      registrations.push((req.data as { name: string }).name);
      return {};
    }, ['*']);
    transportService.setActionHandler(WHO_AM_I, async (_req, context) => {
      contexts.push(context);
      return { caller: context?.caller };
    }, ['*']);
    receiver = new HTTPTransportAdapter(port, { serviceName: 'receiver', privateKey: receiverSelf.privateText, trustedKeys: TRUSTED });
    await receiver.init();
  });

  after(async () => {
    await receiver.shutdown();
  });

  afterEach(() => {
    charges = 0;
    registrations = [];
    contexts = [];
    capture.lines = [];
    assert.deepEqual(escapedErrors.splice(0), [], 'an error escaped the adapter');
  });

  interface Answer {
    status: number;
    body: string;
  }

  function post(body: string | Buffer, headers: http.OutgoingHttpHeaders): Promise<Answer> {
    return new Promise((resolve, reject) => {
      const req = http.request({
        host: '127.0.0.1', port, method: 'POST', path: '/http-transport', agent: false,
        headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(body), ...headers },
      }, res => {
        let text = '';
        res.setEncoding('utf8');
        res.on('data', chunk => { text += chunk; });
        res.on('end', () => resolve({ status: res.statusCode ?? 0, body: text }));
      });
      req.setTimeout(2000, () => { req.destroy(); reject(new Error('no answer within 2s')); });
      req.on('error', reject);
      req.end(body);
    });
  }

  function signedHeaders(caller: string, key: KeyObject, body: Buffer, timestamp = Date.now()): http.OutgoingHttpHeaders {
    const signature = sign(null, Buffer.concat([Buffer.from(`${caller}\n${timestamp}\n`), body]), key);
    return {
      'X-Transport-Caller': caller,
      'X-Transport-Timestamp': String(timestamp),
      'X-Transport-Signature': signature.toString('base64'),
    };
  }

  function messageBody(action: string, data: object = { note: MARKER }): Buffer {
    return Buffer.from(JSON.stringify(CorrelatedMessage.create('correlation-1', action, 'HTTP', data)));
  }

  function sender(pair: Pair, name: string): InstanceType<typeof HTTPTransportAdapter> {
    return new HTTPTransportAdapter(0, { serviceName: name, privateKey: pair.privateText });
  }

  async function assertRefused(answer: Answer, line: string): Promise<void> {
    assert.equal(answer.status, 403);
    assert.ok(JSON.parse(answer.body).error);
    assert.equal(charges, 0, 'the action ran');
    assert.equal(registrations.length, 0, 'the action ran');
    assert.match(await waitForLine('Request rejected'), /^Request rejected: POST \/http-transport 403 \(\d+ bytes\)$/);
    assert.equal(await waitForLine('Request refused'), line);
    assert.ok(capture.lines.every(l => !l.includes(MARKER)), 'a line holds the body');
    assert.ok(capture.lines.every(l => !l.includes(gateway.publicText) && !l.includes(gateway.privateText)), 'a line holds a key');
  }

  it('runs a signed call from an allowed caller', async () => {
    const reply = await sender(gateway, 'gateway').send(CorrelatedMessage.create('c', CHARGE, 'HTTP', {}), { host: '127.0.0.1', port });

    assert.deepEqual(reply.data, { charged: true });
    assert.equal(charges, 1);
  });

  it('accepts either of two keys listed for one caller', async () => {
    await sender(gatewayNext, 'gateway').send(CorrelatedMessage.create('c', CHARGE, 'HTTP', {}), { host: '127.0.0.1', port });

    assert.equal(charges, 1);
  });

  it('lets any known caller run an action open to all of them', async () => {
    await sender(billing, 'billing').send(CorrelatedMessage.create('c', REGISTER, 'HTTP', { name: 'billing' }), { host: '127.0.0.1', port });
    await sender(kafka, 'kafka').send(CorrelatedMessage.create('c', REGISTER, 'HTTP', { name: 'kafka' }), { host: '127.0.0.1', port });

    assert.deepEqual(registrations, ['billing', 'kafka']);
  });

  it('hands the handler the caller that signed the call', async () => {
    const reply = await sender(billing, 'billing').send(CorrelatedMessage.create('c', WHO_AM_I, 'HTTP', {}), { host: '127.0.0.1', port });

    assert.deepEqual(contexts, [{ caller: 'billing' }]);
    assert.deepEqual(reply.data, { caller: 'billing' });
  });

  it('hands the handler the signer, whatever caller name the message itself carries', async () => {
    const message = { ...CorrelatedMessage.create('c', WHO_AM_I, 'HTTP', { caller: 'gateway' }), caller: 'gateway' };
    const body = Buffer.from(JSON.stringify(message));

    const answer = await post(body, signedHeaders('billing', billing.privateKey, body));

    assert.equal(answer.status, 200);
    assert.deepEqual(contexts, [{ caller: 'billing' }]);
  });

  it('hands the handler the caller of a call sent by the published 1.1.0 adapter', async () => {
    const published = new PublishedHTTPTransportAdapter(0, { serviceName: 'kafka', privateKey: kafka.privateText });

    const reply = await published.send(CorrelatedMessage.create('c', WHO_AM_I, 'HTTP', {}), { host: '127.0.0.1', port });

    assert.deepEqual(contexts, [{ caller: 'kafka' }]);
    assert.deepEqual(reply.data, { caller: 'kafka' });
  });

  it('accepts a signature made by openssl, as a shell script makes it', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'openssl-sign-'));
    const body = messageBody(REGISTER, { name: 'kafka' });
    const timestamp = String(Date.now());
    writeFileSync(join(dir, 'key.der'), kafka.privateKey.export({ format: 'der', type: 'pkcs8' }));
    writeFileSync(join(dir, 'signed'), Buffer.concat([Buffer.from(`kafka\n${timestamp}\n`), body]));
    const signature = execFileSync('openssl', ['pkeyutl', '-sign', '-rawin', '-keyform', 'DER', '-inkey', join(dir, 'key.der'), '-in', join(dir, 'signed')]);

    const answer = await post(body, {
      'X-Transport-Caller': 'kafka',
      'X-Transport-Timestamp': timestamp,
      'X-Transport-Signature': signature.toString('base64'),
    });

    assert.equal(answer.status, 200);
    assert.deepEqual(registrations, ['kafka']);
  });

  it('refuses an unsigned call', async () => {
    await assertRefused(await post(messageBody(CHARGE), {}), 'Request refused: - - unsigned');
  });

  it('refuses a call that names a caller but carries no signature', async () => {
    const answer = await post(messageBody(CHARGE), { 'X-Transport-Caller': 'gateway', 'X-Transport-Timestamp': String(Date.now()) });

    await assertRefused(answer, 'Request refused: gateway - unsigned');
  });

  it('refuses a caller with no known key', async () => {
    const body = messageBody(CHARGE);

    await assertRefused(await post(body, signedHeaders('intruder', stranger.privateKey, body)), 'Request refused: intruder - unknown caller');
  });

  it('refuses a caller name that is not a service name, without logging it', async () => {
    const body = messageBody(CHARGE);
    const answer = await post(body, signedHeaders(`x${MARKER}`.toUpperCase(), stranger.privateKey, body));

    await assertRefused(answer, 'Request refused: - - unsigned');
  });

  it('refuses a known caller signing with another key', async () => {
    const body = messageBody(CHARGE);

    await assertRefused(await post(body, signedHeaders('gateway', stranger.privateKey, body)), 'Request refused: gateway - bad signature');
  });

  it('refuses a body changed after signing', async () => {
    const body = messageBody(CHARGE, { amount: 100, note: MARKER });
    const headers = signedHeaders('gateway', gateway.privateKey, body);
    const changed = Buffer.from(body.toString().replace('100', '900'));

    await assertRefused(await post(changed, headers), 'Request refused: gateway - bad signature');
  });

  it('refuses a signature moved to another caller name', async () => {
    const body = messageBody(CHARGE);
    const headers = { ...signedHeaders('gateway', gateway.privateKey, body), 'X-Transport-Caller': 'billing' };

    await assertRefused(await post(body, headers), 'Request refused: billing - bad signature');
  });

  it('refuses a call signed more than 30 seconds ago, or ahead', async () => {
    for (const offset of [-31_000, 31_000]) {
      const body = messageBody(CHARGE);
      await assertRefused(await post(body, signedHeaders('gateway', gateway.privateKey, body, Date.now() + offset)), 'Request refused: gateway - stale');
      capture.lines = [];
    }
  });

  it('accepts a call signed 29 seconds ago', async () => {
    const body = messageBody(CHARGE);

    assert.equal((await post(body, signedHeaders('gateway', gateway.privateKey, body, Date.now() - 29_000))).status, 200);
    assert.equal(charges, 1);
  });

  it('refuses the same call sent twice, and runs it once', async () => {
    const body = messageBody(CHARGE);
    const headers = signedHeaders('gateway', gateway.privateKey, body);

    assert.equal((await post(body, headers)).status, 200);
    assert.equal(charges, 1);
    charges = 0;
    await assertRefused(await post(body, headers), `Request refused: gateway ${CHARGE} replayed`);
  });

  it('refuses a caller the action does not allow', async () => {
    const reply = sender(billing, 'billing').send(CorrelatedMessage.create('c', CHARGE, 'HTTP', { note: MARKER }), { host: '127.0.0.1', port });

    await assert.rejects(reply, (err: unknown) => err instanceof BaseError && err.code === 403 && /not allowed/.test(err.message));
    await assertRefused({ status: 403, body: '{"error":"x"}' }, `Request refused: billing ${CHARGE} not allowed`);
  });

  it('refuses an action the service does not handle, like a forbidden one', async () => {
    const body = messageBody('things.unknown');

    await assertRefused(await post(body, signedHeaders('gateway', gateway.privateKey, body)), 'Request refused: gateway things.unknown not allowed');
  });

  it('refuses an unsigned call before telling whether its action exists', async () => {
    await assertRefused(await post(messageBody('things.unknown'), {}), 'Request refused: - - unsigned');
  });

  it('answers 400 to a signed message without an id, and runs nothing', async () => {
    const body = Buffer.from(JSON.stringify({ correlation_id: 'c', action: CHARGE, transport: 'HTTP', data: {} }));

    assert.equal((await post(body, signedHeaders('gateway', gateway.privateKey, body))).status, 400);
    assert.equal(charges, 0);
  });

  it('answers 403, not 400, to an unsigned body that is not JSON', async () => {
    await assertRefused(await post(Buffer.from('{'), {}), 'Request refused: - - unsigned');
  });

  it('still answers 400 to a signed body that is not JSON', async () => {
    const body = Buffer.from('{');

    assert.equal((await post(body, signedHeaders('gateway', gateway.privateKey, body))).status, 400);
  });
});

describe('HTTPTransportAdapter sender errors', () => {
  let server: http.Server;
  let port: number;
  let status = 200;
  let reply = '';

  before(async () => {
    server = http.createServer((req, res) => {
      req.resume();
      req.on('end', () => {
        res.writeHead(status, { 'Content-Type': 'application/json' });
        res.end(reply);
      });
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
    port = (server.address() as AddressInfo).port;
  });

  after(async () => {
    await new Promise<void>(resolve => server.close(() => resolve()));
  });

  afterEach(() => {
    assert.deepEqual(escapedErrors.splice(0), [], 'an error escaped the adapter');
  });

  for (const [code, text] of [[400, 'Request body is not valid JSON'], [403, 'Caller is not allowed to send this action'], [404, 'Not found'], [413, 'Request body is too large']] as const) {
    it(`turns a ${code} answer into an error with that status and text`, async () => {
      status = code;
      reply = JSON.stringify({ error: text });

      await assert.rejects(
        new HTTPTransportAdapter().send(CorrelatedMessage.create('c', CHARGE, 'HTTP', {}), { host: '127.0.0.1', port }),
        (err: unknown) => err instanceof BaseError && err.code === code && err.message === text,
      );
    });
  }

  it('turns an answer that is not a message into an error instead of crashing', async () => {
    status = 200;
    reply = 'not json';

    await assert.rejects(
      new HTTPTransportAdapter().send(CorrelatedMessage.create('c', CHARGE, 'HTTP', {}), { host: '127.0.0.1', port }),
      (err: unknown) => err instanceof BaseError,
    );
  });

  it('sends no signature headers when it has no signing options', async () => {
    let seen: http.IncomingHttpHeaders = {};
    server.once('request', req => { seen = req.headers; });
    status = 200;
    reply = JSON.stringify(CorrelatedMessage.create('c', CHARGE, 'HTTP', {}));

    await new HTTPTransportAdapter().send(CorrelatedMessage.create('c', CHARGE, 'HTTP', {}), { host: '127.0.0.1', port });

    assert.equal(seen['x-transport-caller'], undefined);
    assert.equal(seen['x-transport-signature'], undefined);
  });
});
