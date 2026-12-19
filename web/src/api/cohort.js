export function sessionBucket(session) {
  let crc = 0xffffffff;
  for (const byte of new TextEncoder().encode(session)) {
    crc ^= byte;
    for (let i = 0; i < 8; i++) crc = (crc >>> 1) ^ (crc & 1 ? 0xedb88320 : 0);
  }
  return ((crc ^ 0xffffffff) >>> 0) % 100;
}

export function pickSession(cohort, ratio) {
  const seed = 'console-' + Date.now().toString(36);
  for (let i = 0; ; i++) {
    const session = seed + '-' + i;
    if (sessionBucket(session) < ratio === (cohort === 'candidate')) return session;
  }
}
