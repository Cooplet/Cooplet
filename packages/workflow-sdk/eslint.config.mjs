import { nodeConfig } from '@docouno/env/eslint';
import { globalIgnores } from 'eslint/config';

export default [...nodeConfig(import.meta.dirname), globalIgnores(['bundle/**'])];
