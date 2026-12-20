import {
  createCipheriv,
  createDecipheriv,
  createHmac,
  randomBytes,
  timingSafeEqual,
} from 'node:crypto';

const VERSION = 0x80;
const HEADER_LENGTH = 25;
const SIGNATURE_LENGTH = 32;
const BLOCK_SIZE = 16;

export interface FernetValue {
  readonly value: string;
  readonly encrypted: boolean;
}

export function requireFernetKey(): void {
  if (configuredFernetKeys().length === 0) throw new Error('Configure AIRFLOW__CORE__FERNET_KEY before rotating keys.');
}

export function encryptFernetValue(value: string): FernetValue {
  const keys = configuredFernetKeys();
  if (keys.length === 0) {
    return { value, encrypted: false };
  }
  const key = keys[0]!;
  const signingKey = key.subarray(0, 16);
  const encryptionKey = key.subarray(16);
  const iv = randomBytes(BLOCK_SIZE);
  const cipher = createCipheriv('aes-128-cbc', encryptionKey, iv);
  const ciphertext = Buffer.concat([cipher.update(value, 'utf8'), cipher.final()]);
  const timestamp = Buffer.alloc(8);
  timestamp.writeBigUInt64BE(BigInt(Math.floor(Date.now() / 1_000)));
  const payload = Buffer.concat([Buffer.from([VERSION]), timestamp, iv, ciphertext]);
  const signature = createHmac('sha256', signingKey).update(payload).digest();
  const token = Buffer.concat([payload, signature]).toString('base64');
  return { value: token.replace(/\+/g, '-').replace(/\//g, '_'), encrypted: true };
}

export function decryptFernetValue(value: string): string {
  const token = decodeToken(value);
  const payload = token.subarray(0, -SIGNATURE_LENGTH);
  const signature = token.subarray(-SIGNATURE_LENGTH);
  for (const key of configuredFernetKeys()) {
    const expected = createHmac('sha256', key.subarray(0, 16)).update(payload).digest();
    if (!timingSafeEqual(signature, expected)) {
      continue;
    }
    const iv = token.subarray(HEADER_LENGTH - BLOCK_SIZE, HEADER_LENGTH);
    const ciphertext = token.subarray(HEADER_LENGTH, -SIGNATURE_LENGTH);
    try {
      const decipher = createDecipheriv('aes-128-cbc', key.subarray(16), iv);
      return Buffer.concat([decipher.update(ciphertext), decipher.final()]).toString('utf8');
    } catch (error) {
      throw new Error('The stored value could not be decrypted.', { cause: error });
    }
  }
  throw new Error('The stored value could not be decrypted with the configured Fernet keys.');
}

function configuredFernetKeys(): readonly Buffer[] {
  const configured = process.env.AIRFLOW__CORE__FERNET_KEY;
  if (configured === undefined || configured.trim().length === 0) {
    return [];
  }
  return configured.split(',').map((part, index) => {
    const encoded = part.trim();
    if (encoded.length === 0) {
      throw new TypeError(`Fernet key ${index + 1} is empty.`);
    }
    const normalized = encoded.replace(/-/g, '+').replace(/_/g, '/');
    const decoded = Buffer.from(normalized, 'base64');
    if (!/^[A-Za-z0-9+\/]{43}=?$/.test(normalized) || decoded.length !== 32 ||
        decoded.toString('base64').replace(/=+$/, '') !== normalized.replace(/=+$/, '')) {
      throw new TypeError(`Fernet key ${index + 1} must decode to 32 bytes.`);
    }
    return decoded;
  });
}

function decodeToken(value: string): Buffer {
  if (!/^[A-Za-z0-9_-]+={0,2}$/.test(value)) {
    throw new Error('The stored value is not a valid Fernet token.');
  }
  const token = Buffer.from(value, 'base64url');
  if (
    token.length < HEADER_LENGTH + BLOCK_SIZE + SIGNATURE_LENGTH ||
    (token.length - HEADER_LENGTH - SIGNATURE_LENGTH) % BLOCK_SIZE !== 0 ||
    token[0] !== VERSION
  ) {
    throw new Error('The stored value is not a valid Fernet token.');
  }
  return token;
}
