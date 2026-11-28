import { mkdir, readFile, readdir, writeFile } from 'node:fs/promises';

const packageDir = new URL('../', import.meta.url);
const bundleDir = new URL('bundle/', packageDir);
const assets = new Map([
  ['index.mjs', 'dist'],
  ['index.d.ts', 'dist'],
  ['worker-barrier.mjs', 'preload'],
  ['node-resolver.mjs', 'preload'],
  ['node-resolve-hook.mjs', 'preload'],
  ['bun-preload.mjs', 'preload'],
  ['bunfig.toml', 'preload'],
]);

const write = process.argv.includes('--write');
if (write) {
  await mkdir(bundleDir, { recursive: true });
}
let differed = false;
for (const [name, source] of assets) {
  const generated = await readFile(new URL(`${source}/${name}`, packageDir));
  const target = new URL(name, bundleDir);
  if (write) {
    await writeFile(target, generated);
  } else {
    const bundled = await readFile(target).catch(() => null);
    if (bundled === null || !generated.equals(bundled)) {
      console.error(`Workflow SDK bundle differs from the build for ${name}`);
      differed = true;
    }
  }
}

for (const name of await readdir(bundleDir).catch((error) => {
  if (error.code === 'ENOENT') {
    return [];
  }
  throw error;
})) {
  if (!assets.has(name)) {
    console.error(`Unexpected file ${name} in the workflow SDK bundle`);
    differed = true;
  }
}
if (differed) {
  console.error(
    "Regenerate with make exec package=workflow-sdk write=1 command='pnpm run bundle:update'",
  );
  process.exitCode = 1;
}
