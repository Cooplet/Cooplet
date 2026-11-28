const sdkUrl = new URL('./index.mjs', import.meta.url).href;

export function resolve(specifier, context, nextResolve) {
  if (specifier === '@cooplet/workflow') {
    return { url: sdkUrl, shortCircuit: true };
  }
  return nextResolve(specifier, context);
}
