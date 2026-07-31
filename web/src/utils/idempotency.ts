interface StoredReservation {
  readonly version: 2;
  readonly generation: number;
  readonly key: string | null;
}

const STORAGE_PREFIX = "oracle.idempotency.";

export async function reserveIdempotencyKey(
  scope: string,
  identity: string,
): Promise<string> {
  const storageKey = reservationStorageKey(scope, identity);
  let reservation = readReservation(window.localStorage.getItem(storageKey));

  while (true) {
    if (reservation.key !== null) return reservation.key;

    const key = await deterministicKey(scope, identity, reservation.generation);
    const latest = readReservation(window.localStorage.getItem(storageKey));
    if (latest.generation !== reservation.generation || latest.key !== null) {
      reservation = latest;
      continue;
    }

    const resolved: StoredReservation = {
      version: 2,
      generation: reservation.generation,
      key,
    };
    window.localStorage.setItem(storageKey, JSON.stringify(resolved));
    return key;
  }
}

export function releaseIdempotencyKey(
  scope: string,
  identity: string,
  key: string,
): void {
  const storageKey = reservationStorageKey(scope, identity);
  const existing = readReservation(window.localStorage.getItem(storageKey));
  if (existing.key !== key) return;
  const released: StoredReservation = {
    version: 2,
    generation: existing.generation + 1,
    key: null,
  };
  window.localStorage.setItem(storageKey, JSON.stringify(released));
}

function reservationStorageKey(scope: string, identity: string): string {
  if (scope.length === 0) {
    throw new Error("Idempotency scope must not be empty.");
  }
  if (identity.length === 0) {
    throw new Error("Idempotency identity must not be empty.");
  }
  return `${STORAGE_PREFIX}${encodeURIComponent(scope)}.${encodeURIComponent(identity)}`;
}

function readReservation(raw: string | null): StoredReservation {
  if (raw === null) return { version: 2, generation: 0, key: null };
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return { version: 2, generation: 0, key: null };
  }
  if (
    typeof parsed !== "object" ||
    parsed === null ||
    !("version" in parsed) ||
    parsed.version !== 2 ||
    !("generation" in parsed) ||
    typeof parsed.generation !== "number" ||
    !Number.isSafeInteger(parsed.generation) ||
    parsed.generation < 0 ||
    !("key" in parsed) ||
    (parsed.key !== null &&
      (typeof parsed.key !== "string" || parsed.key.length < 8 || parsed.key.length > 128))
  ) {
    return { version: 2, generation: 0, key: null };
  }
  return { version: 2, generation: parsed.generation, key: parsed.key };
}

async function deterministicKey(
  scope: string,
  identity: string,
  generation: number,
): Promise<string> {
  if (crypto.subtle === undefined) {
    throw new Error("Secure browser hashing is required to reserve this operation.");
  }
  const encoded = new TextEncoder().encode(JSON.stringify([scope, identity, generation]));
  const digest = await crypto.subtle.digest("SHA-256", encoded);
  const hex = Array.from(new Uint8Array(digest), (byte) => byte.toString(16).padStart(2, "0")).join(
    "",
  );
  return `oracle-${hex}`;
}
