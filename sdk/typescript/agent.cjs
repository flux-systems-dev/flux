'use strict';

let esmPromise = null;
function loadEsm() {
  if (!esmPromise) {
    esmPromise = import('./agent.mjs');
  }
  return esmPromise;
}

function agent(nameOrFn, maybeFn) {
  if (typeof nameOrFn === 'function') {
    const inferred = nameOrFn.name;
    if (!inferred) {
      throw new TypeError("Anonymous functions passed to agent() must specify an explicit name");
    }
    return { kind: 'agent', name: inferred, fn: nameOrFn };
  }
  return { kind: 'agent', name: String(nameOrFn).trim(), fn: maybeFn };
}

function entity(name, spec) {
  return {
    kind: 'entity',
    name: String(name).trim(),
    initialState: typeof spec?.initialState === 'function' ? spec.initialState : () => ({}),
    compactEvery: Math.max(1, Number(spec?.compactEvery ?? 200)),
    handlers: spec?.handlers ?? {},
    shared: spec?.shared ?? {},
  };
}

const FluxAgentClient = {
  async connect(options = {}) {
    const mod = await loadEsm();
    return mod.FluxAgentClient.connect(options);
  },
};

async function serve(items, options = {}) {
  const mod = await loadEsm();
  return mod.serve(items, options);
}

module.exports = {
  agent,
  entity,
  Client: FluxAgentClient,
  FluxAgentClient,
  serve,
  loadEsm,
};
