import type { AesGcmPayloadCodec, FluxConnectOptions } from './index.d.ts';

export class FluxError extends Error {}
export class FluxDeterminismError extends FluxError {}
export class FluxNondeterminismError extends FluxError {}
export class FluxNonRetryableError extends FluxError {}
export class FluxCancelledError extends FluxError {}

export class FluxStepError extends FluxError {
  readonly stepName: string;
  readonly rawMessage: string;
  readonly errorType: string;
  constructor(stepName: string, message: string, errorType?: string);
}

export interface StepRunOptions {
  retries?: number;
  timeout?: string | number;
  local?: boolean;
  taskQueue?: string;
}

export interface WaitForOptions {
  timeout?: string | number;
}

export interface BestOfNCandidateOptions<T> {
  score: (candidate: T) => number | bigint | Promise<number | bigint>;
  timeout?: string | number;
}

export interface BestOfNOutcome<T> {
  winner: T;
  winnerScore: number;
  winnerRunId: string;
  forkLatencyNs: number;
  prunedCount: number;
  allResults: Array<T | null>;
}

export declare class Context {
  readonly workflowId: string;
  readonly runId: string;
  readonly namespace: string;
  readonly taskQueue: string;
  readonly isCancelRequested: boolean;

  now(): Date;
  uuid(): string;
  random(): number;
  setQueryHandler(name: string, fn: (...args: any[]) => unknown): void;

  run<T>(stepName: string, fn: () => T | Promise<T>, options?: StepRunOptions): Promise<T>;
  sleep(duration: string | number): Promise<void>;
  waitFor<T = unknown>(signalName: string, options?: WaitForOptions): Promise<T>;
  awakeable<T = unknown>(options?: WaitForOptions): [string, PromiseLike<T>];
  bestOfN<T>(
    branchCount: number,
    candidateFn: (branchIndex: number) => T | Promise<T>,
    options: BestOfNCandidateOptions<T>
  ): Promise<BestOfNOutcome<T>>;
  continueAsNew(...args: unknown[]): never;
}

export interface AgentDef<Args extends any[] = any[], R = any> {
  readonly kind: 'agent';
  readonly name: string;
  readonly fn: (ctx: Context, ...args: Args) => Promise<R>;
}

export interface EntitySpec<State = any> {
  initialState?: () => State;
  compactEvery?: number;
  handlers?: Record<string, (this: { key: string; state: State }, ctx: Context, ...args: any[]) => Promise<any>>;
  shared?: Record<string, (this: { key: string; state: State }, state: State, ...args: any[]) => any>;
}

export interface EntityDef<State = any> extends EntitySpec<State> {
  readonly kind: 'entity';
  readonly name: string;
}

export declare function agent<Args extends any[], R>(
  name: string,
  fn: (ctx: Context, ...args: Args) => Promise<R>
): AgentDef<Args, R>;
export declare function agent<Args extends any[], R>(
  fn: (ctx: Context, ...args: Args) => Promise<R>
): AgentDef<Args, R>;

export declare function entity<State = any>(name: string, spec: EntitySpec<State>): EntityDef<State>;

export declare class AgentHandle<R = unknown> {
  readonly workflowId: string;
  readonly runId: string;
  result(options?: { timeoutMs?: number }): Promise<R>;
  signal(signalName: string, payload?: unknown): Promise<void>;
  query<Q = unknown>(queryName: string, ...args: unknown[]): Promise<Q>;
  cancel(): Promise<void>;
}

export interface AgentStartOptions {
  id?: string;
  taskQueue?: string;
  requestId?: string;
  timeoutMs?: number;
}

export declare class FluxAgentClient {
  readonly namespace: string;
  readonly codec: AesGcmPayloadCodec | null;
  static connect(options?: FluxConnectOptions): Promise<FluxAgentClient>;
  start<Args extends any[], R>(agentDef: AgentDef<Args, R>, ...args: Args): Promise<AgentHandle<R>>;
  start<R = unknown>(workflowName: string, ...args: unknown[]): Promise<AgentHandle<R>>;
  startWithOptions<Args extends any[], R>(
    agentDef: AgentDef<Args, R>,
    options: AgentStartOptions,
    ...args: Args
  ): Promise<AgentHandle<R>>;
  startWithOptions<R = unknown>(
    workflowName: string,
    options: AgentStartOptions,
    ...args: unknown[]
  ): Promise<AgentHandle<R>>;
  run<Args extends any[], R>(agentDef: AgentDef<Args, R>, ...args: Args): Promise<R>;
  runWithOptions<Args extends any[], R>(
    agentDef: AgentDef<Args, R>,
    options: AgentStartOptions,
    ...args: Args
  ): Promise<R>;
  getHandle<R = unknown>(workflowId: string, runId?: string): AgentHandle<R>;
  entity(entityDef: EntityDef<any>, key: string, options?: { taskQueue?: string }): Record<string, any> & {
    readonly workflowId: string;
    readonly key: string;
  };
  signal(workflowId: string, signalName: string, payload?: unknown, options?: { runId?: string }): Promise<void>;
  query<Q = unknown>(workflowId: string, queryName: string, ...args: unknown[]): Promise<Q>;
  resolveAwakeable(token: string, value?: unknown): Promise<void>;
  rejectAwakeable(token: string, reason: string): Promise<void>;
  close(): Promise<void>;
}

export { FluxAgentClient as Client, AesGcmPayloadCodec };

export interface WorkerOptions {
  taskQueue?: string;
  workflowPollers?: number;
  activityPollers?: number;
  identity?: string;
}

export declare class Worker {
  constructor(
    client: FluxAgentClient,
    items: Array<AgentDef<any, any> | EntityDef<any> | ((ctx: Context, ...args: any[]) => Promise<any>)>,
    options?: WorkerOptions
  );
  start(): this;
  stop(): Promise<void>;
  withRun<T>(fn: () => Promise<T>): Promise<T>;
  run(): Promise<void>;
}

export declare function serve(
  items: Array<AgentDef<any, any> | EntityDef<any> | ((ctx: Context, ...args: any[]) => Promise<any>)>,
  options?: WorkerOptions & FluxConnectOptions & { client?: FluxAgentClient }
): Promise<void>;
