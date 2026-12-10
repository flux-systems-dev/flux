// Package fluxtemporal is the canonical Flux companion for the Temporal Go SDK (go.temporal.io/sdk).
//
// It provides:
//   - Dial: Environment-aware 1-call client connection with exact loopback TLS auto-detection,
//     128 MiB gRPC frame limits + 60s WAN large-payload unary deadline floor, and optional E2EE.
//   - AesGcmPayloadCodec: Cross-language AES-256-GCM PayloadCodec byte-compatible with Python
//     flux_temporal.AesGcmPayloadCodec, TypeScript @flux-systems/temporal, and Flux Web Console.
//   - ForkWorkflow, PruneBranches, BestOfN[T], and TreeSearch[T]: Sub-microsecond Copy-on-Write
//     speculative branching, candidate scoring, and O(1) loser pruning over standard Temporal gRPC.
package fluxtemporal

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	querypb "go.temporal.io/api/query/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	Version              = "0.2.0"
	MaxForkBranches      = 128
	DefaultMaxMsgBytes   = 128 * 1024 * 1024
	DefaultMinUnaryFloor = 60 * time.Second

	EncodingEncrypted = "binary/encrypted"
	CipherAes256Gcm   = "AES-256-GCM-HKDF-SHA256"
)

// Options configures fluxtemporal.Dial. Zero-value fields automatically resolve from
// FLUX_ADDRESS, FLUX_NAMESPACE, FLUX_API_KEY, and FLUX_E2EE_KEY environment variables.
type Options struct {
	HostPort       string
	Namespace      string
	APIKey         string
	TLS            *bool
	TLSConfig      *tls.Config
	EncryptionKey  []byte
	Passphrase     string
	KeyID          string
	DataConverter  converter.DataConverter
	MinRPCTimeout  time.Duration
	ClientOptions  client.Options
}

// ChildBranch identifies a single forked execution branch.
type ChildBranch struct {
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
}

// ForkResult holds the response from ForkWorkflow.
type ForkResult struct {
	WorkflowID      string        `json:"workflow_id"`
	ForkLatencyNs   int64         `json:"fork_latency_ns"`
	RunIDs          []string      `json:"run_ids"`
	ChildExecutions []ChildBranch `json:"child_executions"`
}

// BestOfNResult holds the winning candidate and telemetry from BestOfN.
type BestOfNResult[T any] struct {
	WinnerRunID   string
	WinnerResult  T
	WinnerScore   float64
	ForkLatencyNs int64
	PrunedCount   int
	AllResults    []T
	BranchErrors  []error
}

// TreeSearchDepthSummary records one depth expansion of TreeSearch.
type TreeSearchDepthSummary struct {
	Depth          int
	ExpandedCount  int
	SurvivorRunIDs []string
	BestScore      float64
	PrunedCount    int
}

// TreeSearchResult holds the winning path and telemetry from TreeSearch.
type TreeSearchResult[T any] struct {
	WinnerRunID        string
	WinnerResult       T
	WinnerScore        float64
	TotalForked        int
	TotalPruned        int
	TotalForkLatencyNs int64
	Depths             []TreeSearchDepthSummary
}

// ForkOptions customizes ForkWorkflow, BestOfN, and TreeSearch.
type ForkOptions struct {
	RequestID          string
	WakeSleepingTimers bool
	PruneParent        *bool
	BranchTimeout      time.Duration
}

// ForkOption mutates ForkOptions.
type ForkOption func(*ForkOptions)

func WithRequestID(id string) ForkOption {
	return func(o *ForkOptions) { o.RequestID = id }
}

func WithWakeSleepingTimers(wake bool) ForkOption {
	return func(o *ForkOptions) { o.WakeSleepingTimers = wake }
}

func WithPruneParent(prune bool) ForkOption {
	return func(o *ForkOptions) { o.PruneParent = &prune }
}

func WithBranchTimeout(d time.Duration) ForkOption {
	return func(o *ForkOptions) { o.BranchTimeout = d }
}

// IsLoopbackEndpoint returns true ONLY when endpoint targets localhost, 127.0.0.1, or ::1.
// Never matches prefix spoofing hostnames like 127.evil.com, 127.0.0.2, or localhost.evil.com.
func IsLoopbackEndpoint(endpoint string) bool {
	s := strings.ToLower(strings.TrimSpace(endpoint))
	if idx := strings.Index(s, "://"); idx != -1 {
		s = s[idx+3:]
	}
	if idx := strings.IndexByte(s, '/'); idx != -1 {
		s = s[:idx]
	}
	if s == "" {
		return false
	}
	if strings.HasPrefix(s, "[") {
		end := strings.IndexByte(s, ']')
		if end == -1 {
			return false
		}
		host := s[1:end]
		return host == "::1" || host == "0:0:0:0:0:0:0:1"
	}
	if strings.Count(s, ":") > 1 {
		return s == "::1" || s == "0:0:0:0:0:0:0:1"
	}
	host := s
	if idx := strings.LastIndexByte(s, ':'); idx != -1 {
		host = s[:idx]
	}
	return host == "localhost" || host == "127.0.0.1"
}

// NormalizeEndpoint strips http(s):// schemes and auto-enables TLS on :443 or non-loopback API key targets.
func NormalizeEndpoint(endpoint string, explicitTLS *bool, apiKey string) (string, bool) {
	trimmed := strings.TrimSpace(endpoint)
	if strings.HasPrefix(trimmed, "https://") {
		clean := strings.TrimRight(trimmed[len("https://"):], "/")
		useTLS := true
		if explicitTLS != nil {
			useTLS = *explicitTLS
		}
		return clean, useTLS
	}
	if strings.HasPrefix(trimmed, "http://") {
		clean := strings.TrimRight(trimmed[len("http://"):], "/")
		useTLS := false
		if explicitTLS != nil {
			useTLS = *explicitTLS
		}
		return clean, useTLS
	}
	clean := strings.TrimRight(trimmed, "/")
	if explicitTLS != nil {
		return clean, *explicitTLS
	}
	autoTLS := strings.HasSuffix(clean, ":443") || (apiKey != "" && !IsLoopbackEndpoint(clean))
	return clean, autoTLS
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// Dial connects a Temporal client pre-configured for Flux (128 MiB CAS frames, 60s WAN deadline floor,
// automatic TLS/API-key detection, and optional AES-256-GCM client-side E2EE).
func Dial(opts Options) (client.Client, error) {
	apiKey := firstNonEmpty(opts.APIKey, os.Getenv("FLUX_API_KEY"), os.Getenv("TEMPORAL_API_KEY"))
	defaultHost := "127.0.0.1:7233"
	if apiKey != "" {
		defaultHost = "grpc.tryflux.dev:443"
	}
	rawHost := firstNonEmpty(
		opts.HostPort,
		opts.ClientOptions.HostPort,
		os.Getenv("FLUX_ADDRESS"),
		os.Getenv("TEMPORAL_ADDRESS"),
		defaultHost,
	)
	ns := firstNonEmpty(
		opts.Namespace,
		opts.ClientOptions.Namespace,
		os.Getenv("FLUX_NAMESPACE"),
		os.Getenv("TEMPORAL_NAMESPACE"),
		"default",
	)
	cleanHost, useTLS := NormalizeEndpoint(rawHost, opts.TLS, apiKey)
	if opts.TLSConfig != nil {
		useTLS = true
	}

	if opts.DataConverter != nil && (len(opts.EncryptionKey) > 0 || opts.Passphrase != "") {
		return nil, errors.New("pass either DataConverter or EncryptionKey/Passphrase, not both")
	}

	dc := opts.DataConverter
	if dc == nil {
		dc = opts.ClientOptions.DataConverter
	}
	if dc == nil {
		pass := firstNonEmpty(opts.Passphrase, os.Getenv("FLUX_E2EE_KEY"), os.Getenv("FLUX_E2EE_PASSPHRASE"))
		if len(opts.EncryptionKey) > 0 {
			codec, err := NewAesGcmPayloadCodec(opts.EncryptionKey, opts.KeyID)
			if err != nil {
				return nil, err
			}
			dc = converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), codec)
		} else if pass != "" {
			codec, err := NewAesGcmPayloadCodecFromPassphrase(pass, opts.KeyID)
			if err != nil {
				return nil, err
			}
			dc = converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), codec)
		}
	}

	minFloor := opts.MinRPCTimeout
	if minFloor <= 0 {
		minFloor = DefaultMinUnaryFloor
	}

	outOpts := opts.ClientOptions
	outOpts.HostPort = cleanHost
	outOpts.Namespace = ns
	if dc != nil {
		outOpts.DataConverter = dc
	}

	if useTLS {
		tlsCfg := opts.TLSConfig
		if tlsCfg == nil {
			tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		outOpts.ConnectionOptions.TLS = tlsCfg
		if apiKey != "" && outOpts.Credentials == nil {
			outOpts.Credentials = client.NewAPIKeyStaticCredentials(apiKey)
		}
	}

	unaryInterceptor := func(
		ctx context.Context,
		method string,
		req, reply any,
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		callOpts ...grpc.CallOption,
	) error {
		callCtx := ctx
		var cancel context.CancelFunc
		if !useTLS && apiKey != "" {
			callCtx = metadata.AppendToOutgoingContext(callCtx, "authorization", "Bearer "+apiKey)
		}
		// Extend Temporal Go SDK's internal 10s default unary RPC deadline when transferring
		// multi-MiB CAS blobs over WAN uplinks, without overriding shorter caller cancellations.
		if !strings.Contains(method, "PollWorkflowTaskQueue") && !strings.Contains(method, "PollActivityTaskQueue") {
			if dl, ok := callCtx.Deadline(); ok {
				rem := time.Until(dl)
				if rem > 8*time.Second && rem < 11*time.Second && minFloor > rem {
					callCtx, cancel = context.WithTimeout(context.WithoutCancel(callCtx), minFloor)
					defer cancel()
				}
			}
		}
		return invoker(callCtx, method, req, reply, cc, callOpts...)
	}

	outOpts.ConnectionOptions.DialOptions = append(
		outOpts.ConnectionOptions.DialOptions,
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(DefaultMaxMsgBytes),
			grpc.MaxCallSendMsgSize(DefaultMaxMsgBytes),
		),
		grpc.WithChainUnaryInterceptor(unaryInterceptor),
	)

	return client.Dial(outOpts)
}

// AesGcmPayloadCodec encrypts Temporal Payloads with AES-256-GCM in the exact wire format used
// by Python flux_temporal.AesGcmPayloadCodec and TypeScript @flux-systems/temporal.
type AesGcmPayloadCodec struct {
	aead  cipher.AEAD
	keyID []byte
}

func NewAesGcmPayloadCodec(rawKey []byte, keyID string) (*AesGcmPayloadCodec, error) {
	if len(rawKey) != 32 {
		return nil, fmt.Errorf("AES-256-GCM key must be 32 bytes (got %d)", len(rawKey))
	}
	block, err := aes.NewCipher(rawKey)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	if keyID == "" {
		keyID = "default"
	}
	return &AesGcmPayloadCodec{aead: aead, keyID: []byte(keyID)}, nil
}

func NewAesGcmPayloadCodecFromPassphrase(passphrase string, keyID string) (*AesGcmPayloadCodec, error) {
	if passphrase == "" {
		return nil, errors.New("passphrase must not be empty")
	}
	sum := sha256.Sum256([]byte(passphrase))
	return NewAesGcmPayloadCodec(sum[:], keyID)
}

func (c *AesGcmPayloadCodec) Encode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	out := make([]*commonpb.Payload, 0, len(payloads))
	for _, p := range payloads {
		if p == nil {
			continue
		}
		plain, err := p.Marshal()
		if err != nil {
			return nil, err
		}
		nonce := make([]byte, c.aead.NonceSize())
		if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
			return nil, err
		}
		sealed := c.aead.Seal(nonce, nonce, plain, nil)
		out = append(out, &commonpb.Payload{
			Metadata: map[string][]byte{
				"encoding":          []byte(EncodingEncrypted),
				"encryption-cipher": []byte(CipherAes256Gcm),
				"encryption-key-id": append([]byte(nil), c.keyID...),
			},
			Data: sealed,
		})
	}
	return out, nil
}

func (c *AesGcmPayloadCodec) Decode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	out := make([]*commonpb.Payload, 0, len(payloads))
	for _, p := range payloads {
		if p == nil || string(p.Metadata["encoding"]) != EncodingEncrypted {
			out = append(out, p)
			continue
		}
		nsz := c.aead.NonceSize()
		if len(p.Data) < nsz+c.aead.Overhead() {
			return nil, errors.New("encrypted payload is truncated (missing 12-byte nonce or GCM tag)")
		}
		plain, err := c.aead.Open(nil, p.Data[:nsz], p.Data[nsz:], nil)
		if err != nil {
			return nil, err
		}
		dec := &commonpb.Payload{}
		if err := dec.Unmarshal(plain); err != nil {
			return nil, err
		}
		out = append(out, dec)
	}
	return out, nil
}

// StartCodecHTTPServer starts a local HTTP /encode + /decode server compatible with Flux Web Console.
func StartCodecHTTPServer(addr string, codec converter.PayloadCodec) (*http.Server, net.Listener, error) {
	if addr == "" {
		addr = "127.0.0.1:8888"
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, nil, err
	}
	inner := converter.NewPayloadCodecHTTPHandler(codec)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Namespace")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		inner.ServeHTTP(w, r)
	})
	srv := &http.Server{Handler: handler}
	go func() { _ = srv.Serve(ln) }()
	return srv, ln, nil
}

func resolveNamespaceFromClient(c client.Client, override string) string {
	if override != "" {
		return override
	}
	if ns := os.Getenv("FLUX_NAMESPACE"); ns != "" {
		return ns
	}
	if ns := os.Getenv("TEMPORAL_NAMESPACE"); ns != "" {
		return ns
	}
	return "default"
}

func rawFluxQuery(
	ctx context.Context,
	c client.Client,
	namespace string,
	workflowID string,
	runID string,
	queryName string,
	payloadObj map[string]any,
) ([]byte, error) {
	rawJSON, err := json.Marshal(payloadObj)
	if err != nil {
		return nil, err
	}
	resp, err := c.WorkflowService().QueryWorkflow(ctx, &workflowservice.QueryWorkflowRequest{
		Namespace: resolveNamespaceFromClient(c, namespace),
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: workflowID,
			RunId:      runID,
		},
		Query: &querypb.WorkflowQuery{
			QueryType: queryName,
			QueryArgs: &commonpb.Payloads{
				Payloads: []*commonpb.Payload{
					{
						Metadata: map[string][]byte{"encoding": []byte("json/plain")},
						Data:     rawJSON,
					},
				},
			},
		},
	})
	if err != nil {
		return nil, err
	}
	if resp.GetQueryResult() == nil || len(resp.GetQueryResult().GetPayloads()) == 0 {
		return []byte("{}"), nil
	}
	return resp.GetQueryResult().GetPayloads()[0].GetData(), nil
}

// ForkWorkflow splits a live workflow execution into branchCount Copy-on-Write sibling branches in ~0.3-5 us.
func ForkWorkflow(
	ctx context.Context,
	c client.Client,
	workflowID string,
	runID string,
	branchCount int,
	opts ...ForkOption,
) (*ForkResult, error) {
	return ForkWorkflowInNamespace(ctx, c, "", workflowID, runID, branchCount, opts...)
}

func ForkWorkflowInNamespace(
	ctx context.Context,
	c client.Client,
	namespace string,
	workflowID string,
	runID string,
	branchCount int,
	opts ...ForkOption,
) (*ForkResult, error) {
	if branchCount < 1 || branchCount > MaxForkBranches {
		return nil, fmt.Errorf("branchCount must be between 1 and %d", MaxForkBranches)
	}
	fo := ForkOptions{}
	for _, fn := range opts {
		fn(&fo)
	}
	reqID := fo.RequestID
	if reqID == "" {
		reqID = uuid.NewString()
	}
	raw, err := rawFluxQuery(ctx, c, namespace, workflowID, runID, "__flux_fork__", map[string]any{
		"branch_count":         branchCount,
		"request_id":           reqID,
		"wake_sleeping_timers": fo.WakeSleepingTimers,
	})
	if err != nil {
		return nil, err
	}
	out := &ForkResult{WorkflowID: workflowID}
	if err := json.Unmarshal(raw, out); err != nil {
		return nil, err
	}
	if len(out.RunIDs) == 0 && len(out.ChildExecutions) > 0 {
		for _, ch := range out.ChildExecutions {
			out.RunIDs = append(out.RunIDs, ch.RunID)
		}
	}
	if len(out.RunIDs) == 0 {
		return nil, errors.New("ForkWorkflow received empty run_ids response (verify server is fluxd)")
	}
	return out, nil
}

// PruneBranches releases losing speculative branch runIDs in O(1) arena ref-count release.
func PruneBranches(
	ctx context.Context,
	c client.Client,
	workflowID string,
	anchorRunID string,
	runIDs []string,
) (int, error) {
	return PruneBranchesInNamespace(ctx, c, "", workflowID, anchorRunID, runIDs)
}

func PruneBranchesInNamespace(
	ctx context.Context,
	c client.Client,
	namespace string,
	workflowID string,
	anchorRunID string,
	runIDs []string,
) (int, error) {
	if len(runIDs) == 0 {
		return 0, nil
	}
	raw, err := rawFluxQuery(ctx, c, namespace, workflowID, anchorRunID, "__flux_prune__", map[string]any{
		"run_ids": runIDs,
	})
	if err != nil {
		return 0, err
	}
	var parsed struct {
		PrunedCount int `json:"pruned_count"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return 0, err
	}
	return parsed.PrunedCount, nil
}

func isTransientTransportErr(err error) bool {
	if err == nil {
		return false
	}
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch st.Code() {
	case codes.DeadlineExceeded, codes.Aborted, codes.Unavailable:
		return true
	default:
		return false
	}
}

// BestOfN forks run into branchCount parallel CoW branches, awaits all candidate results,
// picks the highest-scoring branch via scoreFn, and prunes all losing branches in O(1).
func BestOfN[T any](
	ctx context.Context,
	c client.Client,
	run client.WorkflowRun,
	branchCount int,
	scoreFn func(T) (float64, error),
	opts ...ForkOption,
) (*BestOfNResult[T], error) {
	return BestOfNInNamespace[T](ctx, c, "", run, branchCount, scoreFn, opts...)
}

func BestOfNInNamespace[T any](
	ctx context.Context,
	c client.Client,
	namespace string,
	run client.WorkflowRun,
	branchCount int,
	scoreFn func(T) (float64, error),
	opts ...ForkOption,
) (*BestOfNResult[T], error) {
	fo := ForkOptions{}
	for _, fn := range opts {
		fn(&fo)
	}
	pruneParent := true
	if fo.PruneParent != nil {
		pruneParent = *fo.PruneParent
	}
	wfID := run.GetID()
	parentRunID := run.GetRunID()

	forkRes, err := ForkWorkflowInNamespace(ctx, c, namespace, wfID, parentRunID, branchCount, opts...)
	if err != nil {
		return nil, err
	}

	n := len(forkRes.RunIDs)
	results := make([]T, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	wg.Add(n)
	for i, rid := range forkRes.RunIDs {
		go func(idx int, branchRunID string) {
			defer wg.Done()
			bCtx := ctx
			var cancel context.CancelFunc
			if fo.BranchTimeout > 0 {
				bCtx, cancel = context.WithTimeout(ctx, fo.BranchTimeout)
				defer cancel()
			}
			var val T
			errs[idx] = c.GetWorkflow(bCtx, wfID, branchRunID).Get(bCtx, &val)
			results[idx] = val
		}(i, rid)
	}
	wg.Wait()

	winnerIdx := -1
	bestScore := math.Inf(-1)
	var firstErr error
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			if isTransientTransportErr(errs[i]) {
				return nil, errs[i]
			}
			if firstErr == nil {
				firstErr = errs[i]
			}
			continue
		}
		sc, scErr := scoreFn(results[i])
		if scErr != nil {
			if firstErr == nil {
				firstErr = scErr
			}
			continue
		}
		if math.IsNaN(sc) {
			continue
		}
		if winnerIdx == -1 || sc > bestScore {
			bestScore = sc
			winnerIdx = i
		}
	}

	if winnerIdx == -1 {
		_, _ = PruneBranchesInNamespace(context.Background(), c, namespace, wfID, forkRes.RunIDs[0], forkRes.RunIDs)
		if firstErr != nil {
			return nil, firstErr
		}
		return nil, errors.New("all candidate branches failed or returned NaN scores")
	}

	winnerRunID := forkRes.RunIDs[winnerIdx]
	toPrune := make([]string, 0, n)
	for i, rid := range forkRes.RunIDs {
		if i != winnerIdx {
			toPrune = append(toPrune, rid)
		}
	}
	containsParent := false
	for _, rid := range forkRes.RunIDs {
		if rid == parentRunID {
			containsParent = true
			break
		}
	}
	if pruneParent && parentRunID != "" && !containsParent {
		toPrune = append(toPrune, parentRunID)
	}
	prunedCount, err := PruneBranchesInNamespace(ctx, c, namespace, wfID, winnerRunID, toPrune)
	if err != nil {
		return nil, err
	}

	return &BestOfNResult[T]{
		WinnerRunID:   winnerRunID,
		WinnerResult:  results[winnerIdx],
		WinnerScore:   bestScore,
		ForkLatencyNs: forkRes.ForkLatencyNs,
		PrunedCount:   prunedCount,
		AllResults:    results,
		BranchErrors:  errs,
	}, nil
}

// TreeSearch performs multi-depth Copy-on-Write Beam Search across live workflow runs.
func TreeSearch[T any](
	ctx context.Context,
	c client.Client,
	rootRun client.WorkflowRun,
	beamWidth int,
	branchFactor int,
	maxDepth int,
	stepFn func(ctx context.Context, branchRun client.WorkflowRun, depth int, idx int) (T, bool, error),
	scoreFn func(T) (float64, error),
	opts ...ForkOption,
) (*TreeSearchResult[T], error) {
	if beamWidth < 1 {
		return nil, errors.New("beamWidth must be >= 1")
	}
	if branchFactor < 1 || branchFactor > MaxForkBranches {
		return nil, fmt.Errorf("branchFactor must be between 1 and %d", MaxForkBranches)
	}
	if maxDepth < 1 {
		return nil, errors.New("maxDepth must be >= 1")
	}
	fo := ForkOptions{}
	for _, fn := range opts {
		fn(&fo)
	}
	pruneParent := true
	if fo.PruneParent != nil {
		pruneParent = *fo.PruneParent
	}

	wfID := rootRun.GetID()
	type frontierNode struct {
		runID string
		run   client.WorkflowRun
	}
	frontier := []frontierNode{{runID: rootRun.GetRunID(), run: rootRun}}
	totalForked := 0
	totalPruned := 0
	var totalForkNs int64
	depths := make([]TreeSearchDepthSummary, 0, maxDepth)

	var winnerRunID string
	var winnerResult T
	winnerScore := math.Inf(-1)

	for depth := 0; depth < maxDepth; depth++ {
		isLast := depth == maxDepth-1
		var candidates []frontierNode
		var parentsToPrune []string
		anchorRunID := ""

		for pIdx, parent := range frontier {
			forkOpts := append([]ForkOption{}, opts...)
			forkOpts = append(forkOpts, WithRequestID(fmt.Sprintf("%s:tree:d%d:p%d:%s", wfID, depth, pIdx, parent.runID)))
			fRes, err := ForkWorkflow(ctx, c, wfID, parent.runID, branchFactor, forkOpts...)
			if err != nil {
				return nil, err
			}
			totalForked += len(fRes.RunIDs)
			totalForkNs += fRes.ForkLatencyNs
			inChildren := false
			for _, rid := range fRes.RunIDs {
				if rid == parent.runID {
					inChildren = true
				}
				anchorRunID = rid
				candidates = append(candidates, frontierNode{
					runID: rid,
					run:   c.GetWorkflow(ctx, wfID, rid),
				})
			}
			if parent.runID != "" && (depth > 0 || pruneParent) && !inChildren {
				parentsToPrune = append(parentsToPrune, parent.runID)
			}
		}

		if len(parentsToPrune) > 0 && anchorRunID != "" {
			pCnt, _ := PruneBranches(ctx, c, wfID, anchorRunID, parentsToPrune)
			totalPruned += pCnt
		}

		type scoredNode struct {
			score float64
			idx   int
			node  frontierNode
			val   T
		}
		vals := make([]T, len(candidates))
		errs := make([]error, len(candidates))
		var wg sync.WaitGroup
		wg.Add(len(candidates))
		for i, cand := range candidates {
			go func(idx int, cn frontierNode) {
				defer wg.Done()
				bCtx := ctx
				var cancel context.CancelFunc
				if fo.BranchTimeout > 0 {
					bCtx, cancel = context.WithTimeout(ctx, fo.BranchTimeout)
					defer cancel()
				}
				if stepFn != nil {
					v, ok, sErr := stepFn(bCtx, cn.run, depth, idx)
					if sErr != nil {
						errs[idx] = sErr
						return
					}
					if ok {
						vals[idx] = v
						return
					}
				}
				var out T
				errs[idx] = cn.run.Get(bCtx, &out)
				vals[idx] = out
			}(i, cand)
		}
		wg.Wait()

		var scored []scoredNode
		var firstErr error
		for i, cand := range candidates {
			if errs[i] != nil {
				if isTransientTransportErr(errs[i]) {
					return nil, errs[i]
				}
				if firstErr == nil {
					firstErr = errs[i]
				}
				continue
			}
			sc, scErr := scoreFn(vals[i])
			if scErr != nil {
				if firstErr == nil {
					firstErr = scErr
				}
				continue
			}
			if math.IsNaN(sc) {
				continue
			}
			scored = append(scored, scoredNode{score: sc, idx: i, node: cand, val: vals[i]})
		}

		if len(scored) == 0 {
			allRids := make([]string, 0, len(candidates))
			for _, cnd := range candidates {
				allRids = append(allRids, cnd.runID)
			}
			if anchorRunID != "" {
				pCnt, _ := PruneBranches(context.Background(), c, wfID, anchorRunID, allRids)
				totalPruned += pCnt
			}
			if firstErr != nil {
				return nil, firstErr
			}
			return nil, fmt.Errorf("all TreeSearch candidates failed at depth %d", depth)
		}

		sort.Slice(scored, func(i, j int) bool {
			if scored[i].score != scored[j].score {
				return scored[i].score > scored[j].score
			}
			return scored[i].idx < scored[j].idx
		})

		keepK := beamWidth
		if isLast {
			keepK = 1
		}
		if keepK > len(scored) {
			keepK = len(scored)
		}
		survivors := scored[:keepK]
		survSet := make(map[string]struct{}, keepK)
		survIDs := make([]string, 0, keepK)
		nextFrontier := make([]frontierNode, 0, keepK)
		for _, sv := range survivors {
			survSet[sv.node.runID] = struct{}{}
			survIDs = append(survIDs, sv.node.runID)
			nextFrontier = append(nextFrontier, sv.node)
		}

		var losers []string
		for _, cand := range candidates {
			if _, ok := survSet[cand.runID]; !ok {
				losers = append(losers, cand.runID)
			}
		}
		prunedHere := 0
		if len(losers) > 0 {
			pCnt, err := PruneBranches(ctx, c, wfID, survivors[0].node.runID, losers)
			if err != nil {
				return nil, err
			}
			prunedHere = pCnt
			totalPruned += pCnt
		}

		depths = append(depths, TreeSearchDepthSummary{
			Depth:          depth,
			ExpandedCount:  len(candidates),
			SurvivorRunIDs: survIDs,
			BestScore:      survivors[0].score,
			PrunedCount:    prunedHere,
		})
		frontier = nextFrontier
		if isLast {
			winnerRunID = survivors[0].node.runID
			winnerResult = survivors[0].val
			winnerScore = survivors[0].score
		}
	}

	return &TreeSearchResult[T]{
		WinnerRunID:        winnerRunID,
		WinnerResult:       winnerResult,
		WinnerScore:        winnerScore,
		TotalForked:        totalForked,
		TotalPruned:        totalPruned,
		TotalForkLatencyNs: totalForkNs,
		Depths:             depths,
	}, nil
}
