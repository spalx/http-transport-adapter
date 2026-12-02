import { createPrivateKey, createPublicKey, sign, verify, KeyObject } from 'crypto';
import { InternalServerError } from '@spalx/rest-pkg';

export const CALLER_HEADER = 'x-transport-caller';
export const TIMESTAMP_HEADER = 'x-transport-timestamp';
export const SIGNATURE_HEADER = 'x-transport-signature';

// In a callers list, any caller whose key the service holds.
export const ANY_CALLER = '*';

export const MAX_CLOCK_SKEW_MS = 30_000;

const SERVICE_NAME_PATTERN = /^[a-z0-9][a-z0-9-]{0,63}$/;
const TIMESTAMP_PATTERN = /^\d{1,16}$/;

// An Ed25519 public key's SPKI DER is this header followed by the raw 32-byte key.
const ED25519_SPKI_HEADER = Buffer.from('302a300506032b6570032100', 'hex');
const ED25519_PUBLIC_KEY_BYTES = 32;

export type RefusalReason = 'unsigned' | 'unknown caller' | 'bad signature' | 'stale' | 'replayed' | 'not allowed';

// Sent back to a refused caller: each names what was wrong with its own request, never a key.
export const REFUSAL_MESSAGES: Record<RefusalReason, string> = {
  'unsigned': 'Request is not signed',
  'unknown caller': 'Unknown caller',
  'bad signature': 'Signature does not match',
  'stale': 'Request time is outside the allowed window',
  'replayed': 'Request was already received',
  'not allowed': 'Caller is not allowed to send this action',
};

export interface HTTPTransportSigningOptions {
  // The name this service signs as, and the name its callers list it under.
  serviceName: string;
  // base64 of the service's Ed25519 private key as PKCS#8 DER.
  privateKey: string;
  // Comma-separated <service name>:<base64 raw Ed25519 public key>. A name may appear more than once, for a key
  // being replaced. Needed by a service that receives calls.
  trustedKeys?: string;
}

export function isServiceName(name: string): boolean {
  return SERVICE_NAME_PATTERN.test(name);
}

export function parseServiceName(name: string): string {
  if (!isServiceName(name)) {
    throw new InternalServerError('HTTP transport service name must be lowercase letters, digits and "-", at most 64');
  }

  return name;
}

// The messages never include the value, which is a secret.
export function parsePrivateKey(text: string): KeyObject {
  let key: KeyObject;
  try {
    key = createPrivateKey({ key: Buffer.from(text, 'base64'), format: 'der', type: 'pkcs8' });
  } catch {
    throw new InternalServerError('HTTP transport private key is not a base64 PKCS#8 DER key');
  }

  if (key.asymmetricKeyType !== 'ed25519') {
    throw new InternalServerError('HTTP transport private key is not an Ed25519 key');
  }

  return key;
}

export function parseTrustedKeys(text: string): Map<string, KeyObject[]> {
  const keys = new Map<string, KeyObject[]>();
  const entries = text.split(',').map(entry => entry.trim()).filter(Boolean);

  entries.forEach((entry, index) => {
    const separator = entry.indexOf(':');
    const name = entry.slice(0, separator);
    const raw = Buffer.from(entry.slice(separator + 1), 'base64');
    if (separator < 1 || !isServiceName(name) || raw.length !== ED25519_PUBLIC_KEY_BYTES) {
      throw new InternalServerError(`HTTP transport trusted key entry ${index + 1} is not <service name>:<base64 Ed25519 public key>`);
    }

    const key = createPublicKey({ key: Buffer.concat([ED25519_SPKI_HEADER, raw]), format: 'der', type: 'spki' });
    keys.set(name, [...(keys.get(name) ?? []), key]);
  });

  return keys;
}

function signedBytes(caller: string, timestamp: string, body: Buffer): Buffer {
  return Buffer.concat([Buffer.from(`${caller}\n${timestamp}\n`), body]);
}

export function signatureHeaders(caller: string, key: KeyObject, body: Buffer): Record<string, string> {
  const timestamp = String(Date.now());

  return {
    [CALLER_HEADER]: caller,
    [TIMESTAMP_HEADER]: timestamp,
    [SIGNATURE_HEADER]: sign(null, signedBytes(caller, timestamp, body), key).toString('base64'),
  };
}

export interface CheckedCaller {
  // The name the call gave, when it is a valid service name; logged, so never anything else.
  caller?: string;
  refusal?: RefusalReason;
}

// A signature of the wrong length makes verify throw on some Node versions rather than return false.
function verifies(bytes: Buffer, key: KeyObject, signature: Buffer): boolean {
  try {
    return verify(null, bytes, key, signature);
  } catch {
    return false;
  }
}

function header(headers: Record<string, string | string[] | undefined>, name: string): string | undefined {
  const value = headers[name];

  return typeof value === 'string' ? value : undefined;
}

// Checks who sent the body, in the order the refusal reasons are listed: the time is checked only once the
// signature holds, so it can't be probed unsigned.
export function checkSignature(
  headers: Record<string, string | string[] | undefined>,
  body: Buffer,
  trustedKeys: Map<string, KeyObject[]>,
  now: number = Date.now(),
): CheckedCaller {
  const caller = header(headers, CALLER_HEADER);
  const timestamp = header(headers, TIMESTAMP_HEADER);
  const signature = header(headers, SIGNATURE_HEADER);

  if (!caller || !isServiceName(caller)) {
    return { refusal: 'unsigned' };
  }
  if (!timestamp || !TIMESTAMP_PATTERN.test(timestamp) || !signature) {
    return { caller, refusal: 'unsigned' };
  }

  const keys = trustedKeys.get(caller);
  if (!keys) {
    return { caller, refusal: 'unknown caller' };
  }

  const bytes = signedBytes(caller, timestamp, body);
  const signatureBytes = Buffer.from(signature, 'base64');
  if (!keys.some(key => verifies(bytes, key, signatureBytes))) {
    return { caller, refusal: 'bad signature' };
  }

  if (Math.abs(now - Number(timestamp)) > MAX_CLOCK_SKEW_MS) {
    return { caller, refusal: 'stale' };
  }

  return { caller };
}

// Remembers each accepted message id for twice the clock window, which covers every time a copy could still pass.
export class SeenMessages {
  private expiries = new Map<string, number>();

  constructor(private readonly ttlMs: number = 2 * MAX_CLOCK_SKEW_MS) {}

  has(caller: string, id: string, now: number = Date.now()): boolean {
    this.sweep(now);

    return this.expiries.has(`${caller}\n${id}`);
  }

  add(caller: string, id: string, now: number = Date.now()): void {
    this.expiries.set(`${caller}\n${id}`, now + this.ttlMs);
  }

  // Entries are added with one fixed lifetime, so the oldest come first.
  private sweep(now: number): void {
    for (const [key, expiry] of this.expiries) {
      if (expiry > now) {
        return;
      }
      this.expiries.delete(key);
    }
  }
}
