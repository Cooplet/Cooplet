import { readSync } from 'node:fs';

export function waitForRegistration() {
  const gate = Buffer.alloc(1);
  if (readSync(0, gate, 0, gate.length, null) !== gate.length || gate[0] !== 0x31) {
    throw new Error('The Node did not register this workflow worker');
  }
}
