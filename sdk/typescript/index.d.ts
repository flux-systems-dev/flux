import type {
  Client as TemporalClient,
  ClientOptions,
  Connection as TemporalConnection,
  ConnectionOptions,
  TLSConfig,
  Workflow,
  WorkflowClient,
  WorkflowHandle,
  WorkflowResultType,
} from '@temporalio/client';

export interface ForkOptions {
  requestId?: string;
  wakeSleepingTimers?: boolean;
  runId?: string;
}

export interface BestOfNOptions extends ForkOptions {
  signal?: AbortSignal;
  pruneParent?: boolean;
  branchTimeoutMs?: number;
  parentRunId?: string;
}

export interface ChildBranch {
  workflowId: string;
  runId: string;
}

export interface ForkResult {
  workflowId: string;
  forkLatencyNs: number;
  runIds: string[];
  childExecutions: ChildBranch[];
}

export interface BestOfNResult<T, S extends number | bigint = number | bigint> {
  winnerRunId: string;
  winnerResult: T;
  winnerScore: S;
  forkLatencyNs: number;
  prunedCount: number;
  allResults: Array<T | unknown>;
}

export interface TreeSearchOptions<T = unknown> {
  beamWidth?: number;
  branchFactor?: number;
  maxDepth?: number;
  stepFn?: (handle: WorkflowHandle<any>, depth: number, candidateIndex: number) => Promise<T | undefined>;
  signal?: AbortSignal;
  wakeSleepingTimers?: boolean;
  pruneParent?: boolean;
  branchTimeoutMs?: number;
  runId?: string;
}

export interface TreeSearchDepthSummary<S extends number | bigint = number | bigint> {
  depth: number;
  expandedCount: number;
  survivorRunIds: string[];
  bestScore: S;
  prunedCount: number;
}

export interface TreeSearchResult<T = unknown, S extends number | bigint = number | bigint> {
  winnerRunId: string;
  winnerResult: T;
  winnerScore: S;
  totalForked: number;
  totalPruned: number;
  totalForkLatencyNs: number;
  depths: Array<TreeSearchDepthSummary<S>>;
}

export interface WirePayload {
  metadata?: Record<string, Uint8Array> | null;
  data?: Uint8Array | null;
}

export declare class AesGcmPayloadCodec {
  static readonly ENCODING = 'binary/encrypted';
  static readonly CIPHER = 'AES-256-GCM-HKDF-SHA256';
  constructor(key: string | Uint8Array, options?: { keyId?: string });
  encode(payloads: WirePayload[]): Promise<WirePayload[]>;
  decode(payloads: WirePayload[]): Promise<WirePayload[]>;
}

export declare function startCodecHttpServer(
  codec: AesGcmPayloadCodec,
  options?: { host?: string; port?: number; allowedOrigin?: string }
): Promise<import('node:http').Server>;

export declare function isLoopbackHost(addr: string): boolean;

export declare function normalizeAddress(
  address?: string,
  tls?: boolean | TLSConfig,
  apiKey?: string
): { address: string; tls: boolean | TLSConfig };

export declare function compareScores(a: number | bigint, b: number | bigint): -1 | 0 | 1;

export declare const Connection: {
  connect(options?: ConnectionOptions): Promise<TemporalConnection>;
};

export declare class Client extends TemporalClient {
  constructor(options?: ClientOptions);
  static connect(options?: FluxConnectOptions): Promise<TemporalClient>;
}

export declare class FluxWorkflowHandle<W extends Workflow = Workflow> {
  readonly workflowId: string;
  readonly runId: string | undefined;
  result(): Promise<WorkflowResultType<W>>;
  cancel(): Promise<void>;
  signal(signalName: string, ...args: unknown[]): Promise<void>;
  query<R = unknown>(queryName: string, ...args: unknown[]): Promise<R>;
  fork(branchCount?: number, options?: ForkOptions): Promise<ForkResult>;
  prune(runIds: Iterable<string>): Promise<number>;
  bestOfN<S extends number | bigint = number>(
    branchCount: number,
    scoreFn: (result: WorkflowResultType<W>) => S | Promise<S>,
    options?: BestOfNOptions
  ): Promise<BestOfNResult<WorkflowResultType<W>, S>>;
  treeSearch<T = WorkflowResultType<W>, S extends number | bigint = number>(
    scoreFn: (result: T) => S | Promise<S>,
    options?: TreeSearchOptions<T>
  ): Promise<TreeSearchResult<T, S>>;
}

export interface FluxConnectOptions extends ConnectionOptions {
  namespace?: string;
  dataConverter?: ClientOptions['dataConverter'];
  encryptionKey?: string | Uint8Array;
  client?: TemporalClient;
}

export declare class FluxClient {
  readonly rawClient: TemporalClient;
  readonly connection: TemporalConnection | null;
  readonly namespace: string;
  static connect(options?: FluxConnectOptions): Promise<FluxClient>;
  getHandle<W extends Workflow = Workflow>(
    workflowId: string,
    runId?: string
  ): FluxWorkflowHandle<W>;
  fork(
    target: WorkflowHandle<any> | FluxWorkflowHandle<any> | string,
    branchCount?: number,
    options?: ForkOptions
  ): Promise<ForkResult>;
  prune(
    target: WorkflowHandle<any> | FluxWorkflowHandle<any> | string,
    runIds: Iterable<string>
  ): Promise<number>;
  bestOfN<W extends Workflow = Workflow, T = WorkflowResultType<W>, S extends number | bigint = number>(
    target: WorkflowHandle<W> | FluxWorkflowHandle<W> | string,
    branchCount: number,
    scoreFn: (result: T) => S | Promise<S>,
    options?: BestOfNOptions
  ): Promise<BestOfNResult<T, S>>;
  treeSearch<T = unknown, S extends number | bigint = number>(
    target: WorkflowHandle<any> | FluxWorkflowHandle<any> | string,
    scoreFn: (result: T) => S | Promise<S>,
    options?: TreeSearchOptions<T>
  ): Promise<TreeSearchResult<T, S>>;
  close(): Promise<void>;
}

export declare function forkWorkflow(
  handle: WorkflowHandle<any> | FluxWorkflowHandle<any>,
  branchCount?: number,
  options?: ForkOptions
): Promise<ForkResult>;
export declare function forkWorkflow(
  client: TemporalClient | WorkflowClient | FluxClient,
  handle: WorkflowHandle<any> | FluxWorkflowHandle<any>,
  branchCount?: number,
  options?: ForkOptions
): Promise<ForkResult>;

export declare function pruneBranches(
  handle: WorkflowHandle<any> | FluxWorkflowHandle<any>,
  runIds: Iterable<string>
): Promise<number>;
export declare function pruneBranches(
  client: TemporalClient | WorkflowClient | FluxClient,
  handle: WorkflowHandle<any> | FluxWorkflowHandle<any>,
  runIds: Iterable<string>
): Promise<number>;

export declare function selectBestBranch<T = unknown, S extends number | bigint = number>(
  client: TemporalClient | WorkflowClient | FluxClient,
  forked: ForkResult,
  scoreFn: (result: T) => S | Promise<S>,
  options?: BestOfNOptions & { workflowId?: string }
): Promise<BestOfNResult<T, S>>;

export declare function bestOfN<
  W extends Workflow = Workflow,
  T = WorkflowResultType<W>,
  S extends number | bigint = number,
>(
  client: TemporalClient | WorkflowClient | FluxClient,
  handle: WorkflowHandle<W> | FluxWorkflowHandle<W>,
  branchCount: number,
  scoreFn: (result: T) => S | Promise<S>,
  options?: BestOfNOptions
): Promise<BestOfNResult<T, S>>;

export declare function treeSearch<T = unknown, S extends number | bigint = number>(
  client: TemporalClient | WorkflowClient | FluxClient,
  rootHandle: WorkflowHandle<any> | FluxWorkflowHandle<any>,
  scoreFn: (result: T) => S | Promise<S>,
  options?: TreeSearchOptions<T>
): Promise<TreeSearchResult<T, S>>;

export { forkWorkflow as fork, pruneBranches as prune };
