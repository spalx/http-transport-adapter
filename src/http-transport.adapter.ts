import http, { createServer, IncomingMessage, ServerResponse, Server } from 'http';
import { ActionHandler, CorrelatedMessage, TransportAdapter, transportService } from '@spalx/transport-pkg';
import { IAppPkg, AppRunPriority } from '@spalx/app-life-cycle-pkg';
import { KeyObject } from 'crypto';
import { BaseError, BadRequestError, InternalServerError } from '@spalx/rest-pkg';
import { httpLogger } from '@spalx/common-loggers-pkg';

import {
  ANY_CALLER,
  HTTPTransportSigningOptions,
  REFUSAL_MESSAGES,
  RefusalReason,
  SeenMessages,
  checkSignature,
  parsePrivateKey,
  parseServiceName,
  parseTrustedKeys,
  signatureHeaders,
} from './call-signing';
import TransportStatusError from './transport-status.error';

const HTTP_TRANSPORT_ENDPOINT = '/http-transport';
const MAX_BODY_BYTES = 32 * 1024 * 1024;

const LOGGABLE_ACTION = /^[A-Za-z0-9_.:-]{1,128}$/;

interface Signing {
  serviceName: string;
  privateKey: KeyObject;
  trustedKeys: Map<string, KeyObject[]>;
}

interface ReceivedBody {
  body: Buffer | null; // null when the body grew past MAX_BODY_BYTES
  bytes: number;
}

class HTTPTransportAdapter extends TransportAdapter implements IAppPkg {
  private server: Server | null = null;
  private port: number;
  private signing: Signing | null = null;
  private seenMessages = new SeenMessages();

  // Without signing options the adapter neither signs what it sends nor checks who calls it.
  constructor(port: number = 0, signing?: HTTPTransportSigningOptions) {
    super();

    this.port = port;
    if (signing) {
      this.signing = {
        serviceName: parseServiceName(signing.serviceName),
        privateKey: parsePrivateKey(signing.privateKey),
        trustedKeys: parseTrustedKeys(signing.trustedKeys ?? ''),
      };
    }
  }

  async init(): Promise<void> {
    const actionHandlers: Record<string, ActionHandler> = transportService.getActionHandlers();
    if (!Object.keys(actionHandlers).length) {
      return;
    }

    if (!this.port) {
      throw new InternalServerError('HTTP transport needs a port in order to consume (receive) actions');
    }

    if (this.signing) {
      this.assertCallersDeclared(Object.keys(actionHandlers));
    }

    this.server = createServer((req: IncomingMessage, res: ServerResponse) => {
      // Node exits on an unhandled rejection, so nothing one request does may escape this catch.
      this.receiveRequest(req, res).catch(err => this.failRequest(req, res, err));
    });

    await new Promise<void>((resolve, reject) => {
      this.server?.listen(this.port, resolve);
      this.server?.on('error', reject);
    });
  }

  async shutdown(): Promise<void> {
    if (this.server) {
      await new Promise<void>((resolve, reject) => {
        this.server?.close(err => err ? reject(err) : resolve());
      });
      this.server = null;
    }
  }

  getName(): string {
    return 'http-transport-adapter';
  }

  getPriority(): number {
    return AppRunPriority.Highest;
  }

  getDependencies(): IAppPkg[] {
    return [transportService];
  }

  async send(req: CorrelatedMessage, options: Record<string, unknown>): Promise<CorrelatedMessage> {
    if (!options['host'] || !options['port']) {
      throw new BadRequestError('Host and/or port missing in transport options');
    }

    return await this.sendHTTPRequest(req, options);
  }

  private async receiveRequest(req: IncomingMessage, res: ServerResponse): Promise<void> {
    if (req.method !== 'POST' || req.url !== HTTP_TRANSPORT_ENDPOINT) {
      this.rejectRequest(req, res, 404, 'Not found', 0);
      return;
    }

    if (Number(req.headers['content-length']) > MAX_BODY_BYTES) {
      this.rejectRequest(req, res, 413, `Request body is larger than ${MAX_BODY_BYTES} bytes`, 0);
      return;
    }

    const { body, bytes } = await this.readBody(req);
    if (!body) {
      this.rejectRequest(req, res, 413, `Request body is larger than ${MAX_BODY_BYTES} bytes`, bytes);
      return;
    }

    let caller: string | undefined;
    if (this.signing) {
      const checked = checkSignature(req.headers, body, this.signing.trustedKeys);
      if (checked.refusal) {
        this.refuseRequest(req, res, checked.caller, undefined, checked.refusal, bytes);
        return;
      }
      caller = checked.caller;
    }

    // Decoded once, so a multi-byte character split across chunks stays whole.
    const text = body.toString('utf8');
    let message: CorrelatedMessage | null;
    try {
      message = text ? JSON.parse(text) : null;
    } catch {
      this.rejectRequest(req, res, 400, 'Request body is not valid JSON', bytes);
      return;
    }

    if (caller && !this.admitMessage(req, res, caller, message, bytes)) {
      return;
    }

    httpLogger.info(`Request received: POST ${HTTP_TRANSPORT_ENDPOINT} ${this.describeMessage(message, text)}`);

    await this.handleHTTPRequest(message, res, caller);
  }

  // Stops gathering at MAX_BODY_BYTES, so an oversized body is never held in memory.
  private readBody(req: IncomingMessage): Promise<ReceivedBody> {
    return new Promise((resolve, reject) => {
      const chunks: Buffer[] = [];
      let bytes = 0;

      const onData = (chunk: Buffer): void => {
        bytes += chunk.length;
        if (bytes > MAX_BODY_BYTES) {
          req.off('data', onData);
          req.off('end', onEnd);
          req.pause();
          chunks.length = 0;
          resolve({ body: null, bytes });
          return;
        }
        chunks.push(chunk);
      };
      const onEnd = (): void => resolve({ body: Buffer.concat(chunks), bytes });

      req.on('data', onData);
      req.on('end', onEnd);
      req.on('error', reject);
    });
  }

  // The connection is closed, so the rest of a refused body is never read.
  private rejectRequest(req: IncomingMessage, res: ServerResponse, status: number, error: string, bytes: number): void {
    httpLogger.warn(`Request rejected: ${req.method} ${this.describePath(req)} ${status} (${bytes} bytes)`);

    res.writeHead(status, { 'Content-Type': 'application/json', Connection: 'close' });
    res.end(JSON.stringify({ error }));
  }

  // A signed call that is not a message goes on to the 400 an unknown action gets: it is its caller's own bug.
  private admitMessage(req: IncomingMessage, res: ServerResponse, caller: string, message: unknown, bytes: number): boolean {
    if (!message || typeof message !== 'object') {
      return true;
    }

    const { id, action } = message as { id?: unknown; action?: unknown };
    const actionName = typeof action === 'string' ? action : '';

    if (typeof id !== 'string' || !id) {
      this.rejectRequest(req, res, 400, 'Message has no id', bytes);
      return false;
    }
    if (this.seenMessages.has(caller, id)) {
      this.refuseRequest(req, res, caller, actionName, 'replayed', bytes);
      return false;
    }

    // An action without a handler has no callers, so a caller can't tell a missing action from a forbidden one.
    const callers = Object.hasOwn(transportService.getActionHandlers(), actionName)
      ? transportService.getActionCallers(actionName) ?? []
      : [];
    if (!callers.includes(caller) && !callers.includes(ANY_CALLER)) {
      this.refuseRequest(req, res, caller, actionName, 'not allowed', bytes);
      return false;
    }

    this.seenMessages.add(caller, id);

    return true;
  }

  private refuseRequest(
    req: IncomingMessage,
    res: ServerResponse,
    caller: string | undefined,
    action: string | undefined,
    reason: RefusalReason,
    bytes: number
  ): void {
    const loggedAction = action === undefined ? '-' : LOGGABLE_ACTION.test(action) ? action : '?';
    httpLogger.warn(`Request refused: ${caller ?? '-'} ${loggedAction} ${reason}`);

    this.rejectRequest(req, res, 403, REFUSAL_MESSAGES[reason], bytes);
  }

  private assertCallersDeclared(actions: string[]): void {
    if (!this.signing?.trustedKeys.size) {
      throw new InternalServerError('HTTP transport has no trusted keys, so it would refuse every call it receives');
    }

    const undeclared = actions.filter(action => !transportService.getActionCallers(action));
    if (undeclared.length) {
      throw new InternalServerError(`HTTP transport actions have no callers declared: ${undeclared.join(', ')}`);
    }
  }

  private failRequest(req: IncomingMessage, res: ServerResponse, err: unknown): void {
    httpLogger.error(`Request failed: ${req.method} ${this.describePath(req)} ${err instanceof Error ? err.message : String(err)}`);

    if (res.headersSent) {
      res.destroy();
      return;
    }

    res.writeHead(500, { 'Content-Type': 'application/json', Connection: 'close' });
    res.end(JSON.stringify({ error: 'Internal Server Error' }));
  }

  // A query string can carry anything, so it stays out of the logs.
  private describePath(req: IncomingMessage): string {
    return (req.url ?? '').split('?')[0];
  }

  // Bodies can carry files and personal data, so only what identifies the message is logged.
  private describeMessage(req: CorrelatedMessage | null, body: string): string {
    return `${req?.action} ${req?.correlation_id} (${Buffer.byteLength(body)} bytes)`;
  }

  // The receiver answers anything but a message with {"error": "<message>"}.
  private describeAnswerError(responseData: string, statusMessage: string | undefined): string {
    try {
      const { error } = JSON.parse(responseData) as { error?: unknown };
      if (typeof error === 'string' && error) {
        return error;
      }
    } catch {
      // Not JSON: fall back to the status text.
    }

    return statusMessage || 'Request failed';
  }

  private getRequestUrl(options: Record<string, unknown>) {
    return `http://${options['host']}:${options['port']}${HTTP_TRANSPORT_ENDPOINT}`;
  }

  private sendHTTPRequest(req: CorrelatedMessage, options: Record<string, unknown>): Promise<CorrelatedMessage> {
    return new Promise((resolve, reject) => {
      const jsonData: string = JSON.stringify(req);
      const body = Buffer.from(jsonData);

      const requestOptions: http.RequestOptions = {
        hostname: options['host'] as string,
        port: options['port'] as number,
        path: HTTP_TRANSPORT_ENDPOINT,
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Content-Length': body.length,
          ...(this.signing ? signatureHeaders(this.signing.serviceName, this.signing.privateKey, body) : {}),
        },
      };

      httpLogger.info(`Request sent: POST ${this.getRequestUrl(options)} ${this.describeMessage(req, jsonData)}`);

      const httpReq = http.request(requestOptions, (res) => {
        const chunks: Buffer[] = [];

        res.on('data', (chunk: Buffer) => {
          chunks.push(chunk);
        });

        res.on('error', (err) => reject(err));

        // A throw here would escape the promise and stop the process, so every outcome settles it instead.
        res.on('end', () => {
          const responseData = Buffer.concat(chunks).toString('utf8');
          httpLogger.info(`Response received: POST ${this.getRequestUrl(options)} ${this.describeMessage(req, responseData)}`);
          try {
            if (res.statusCode !== 200) {
              throw new TransportStatusError(res.statusCode ?? 500, this.describeAnswerError(responseData, res.statusMessage));
            }
            resolve(CorrelatedMessage.parse(responseData));
          } catch (err) {
            reject(err);
          }
        });
      });

      httpReq.on('error', (err) => reject(err));
      httpReq.end(body);
    });
  }

  // caller is the sender the signature proved, never a name taken from the message; undefined without signing options.
  private async handleHTTPRequest(req: CorrelatedMessage | null, res: ServerResponse, caller: string | undefined): Promise<void> {
    const actionHandlers: Record<string, ActionHandler> = transportService.getActionHandlers();

    try {
      if (!req || !actionHandlers[req.action]) {
        throw new BadRequestError(`Invalid action provided: ${req?.action}`);
      }

      const handler: ActionHandler = actionHandlers[req.action];
      if (!handler) {
        throw new InternalServerError(`Handler not defined for action: ${req.action}`);
      }

      await this.executeActionHandler(handler, req, res, caller);
    } catch (error) {
      let status = 500;
      let errorMessage = 'Internal Server Error';

      if (error instanceof BaseError) {
        status = error.code;
        errorMessage = error.message;
      }

      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: errorMessage }));
    }
  }

  private async executeActionHandler(
    handler: ActionHandler,
    req: CorrelatedMessage,
    res: ServerResponse,
    caller: string | undefined
  ): Promise<void> {
    let error: unknown | undefined;
    let responseData: object | undefined;

    try {
      responseData = await handler(req, { caller });
    } catch (err) {
      error = err;
    } finally {
      res.writeHead(200, { 'Content-Type': 'application/json' });

      const response: CorrelatedMessage = CorrelatedMessage.create(
        req.correlation_id,
        req.action,
        req.transport,
        responseData,
        error
      );

      res.end(JSON.stringify(response));
    }
  }
}

export default HTTPTransportAdapter;
