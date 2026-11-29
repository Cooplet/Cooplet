import { plugin } from 'bun';
import * as sdk from './index.mjs';
import { waitForRegistration } from './worker-barrier.mjs';

waitForRegistration();
plugin({
  name: 'Cooplet Workflow SDK',
  setup(build) {
    build.module('@cooplet/workflow', () => ({ exports: sdk, loader: 'object' }));
  },
});
