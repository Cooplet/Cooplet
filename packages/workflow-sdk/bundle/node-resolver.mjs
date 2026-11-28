import * as module from 'node:module';
import { resolve } from './node-resolve-hook.mjs';
import { waitForRegistration } from './worker-barrier.mjs';

waitForRegistration();
if (typeof module.registerHooks === 'function') {
  module.registerHooks({ resolve });
} else {
  module.register('./node-resolve-hook.mjs', import.meta.url);
}
