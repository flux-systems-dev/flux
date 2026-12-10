package fluxtemporal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

func TestIsLoopbackAndNormalizeEndpoint(t *testing.T) {
	loopbacks := []string{
		"127.0.0.1:7233",
		"localhost:7233",
		"LOCALHOST:7233",
		"[::1]:7233",
		"::1",
		"[0:0:0:0:0:0:0:1]:7233",
	}
	for _, lo := range loopbacks {
		if !IsLoopbackEndpoint(lo) {
			t.Fatalf("expected loopback=true for %q", lo)
		}
		_, useTLS := NormalizeEndpoint(lo, nil, "flx_key_key")
		if useTLS {
			t.Fatalf("expected tls=false for %q", lo)
		}
	}

	remotes := []string{
		"127.evil.com:7233",
		"127.0.0.2:7233",
		"localhost.evil.com:7233",
		"0.0.0.0:7233",
		"[::]:7233",
		"cluster.tryflux.dev:7233",
		"grpc.tryflux.dev:443",
	}
	for _, rem := range remotes {
		if IsLoopbackEndpoint(rem) {
			t.Fatalf("expected loopback=false for %q", rem)
		}
		_, useTLS := NormalizeEndpoint(rem, nil, "flx_key_key")
		if !useTLS {
			t.Fatalf("expected tls=true for %q", rem)
		}
	}
}

func TestAesGcmPayloadCodecRoundtrip(t *testing.T) {
	codec, err := NewAesGcmPayloadCodecFromPassphrase("flux-shared-secret-key", "k1")
	if err != nil {
		t.Fatal(err)
	}
	orig := &commonpb.Payload{
		Metadata: map[string][]byte{"encoding": []byte("json/plain")},
		Data:     []byte(`{"model":"claude-sonnet","score":99}`),
	}
	enc, err := codec.Encode([]*commonpb.Payload{orig})
	if err != nil {
		t.Fatal(err)
	}
	if string(enc[0].Metadata["encoding"]) != EncodingEncrypted {
		t.Fatalf("unexpected encoding %q", enc[0].Metadata["encoding"])
	}
	if bytes.Contains(enc[0].Data, []byte("claude-sonnet")) {
		t.Fatal("plaintext leaked in encrypted payload")
	}
	dec, err := codec.Decode(enc)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(dec[0].Data, orig.Data) {
		t.Fatalf("roundtrip mismatch: got %s", dec[0].Data)
	}
}

type rolloutResult struct {
	Branch int     `json:"branch"`
	Score  float64 `json:"score"`
	Hash   string  `json:"hash"`
}

func verifyLargeBlobActivity(ctx context.Context, blob []byte) (string, error) {
	sum := sha256.Sum256(blob)
	return fmt.Sprintf("%x", sum[:8]), nil
}

func speculativeGoWorkflow(ctx workflow.Context, blob []byte) (rolloutResult, error) {
	stage := "init"
	if err := workflow.SetQueryHandler(ctx, "stage", func() (string, error) {
		return stage, nil
	}); err != nil {
		return rolloutResult{}, err
	}

	ao := workflow.ActivityOptions{StartToCloseTimeout: 15 * time.Second}
	actCtx := workflow.WithActivityOptions(ctx, ao)
	var digest string
	if err := workflow.ExecuteActivity(actCtx, verifyLargeBlobActivity, blob).Get(ctx, &digest); err != nil {
		return rolloutResult{}, err
	}

	stage = "barrier"
	if err := workflow.Sleep(ctx, 10*time.Minute); err != nil {
		return rolloutResult{}, err
	}

	info := workflow.GetInfo(ctx)
	runID := info.WorkflowExecution.RunID
	branchNum := 0
	if len(runID) >= 4 {
		v, err := strconv.ParseInt(runID[len(runID)-4:], 16, 64)
		if err == nil {
			branchNum = int(v)
		}
	}
	return rolloutResult{
		Branch: branchNum,
		Score:  float64(100 + branchNum*10),
		Hash:   digest,
	}, nil
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func TestLiveFluxdE2EDialEncryptedCasAndBestOfN(t *testing.T) {
	fluxdBin := filepath.Clean("../../target/release/fluxd")
	if _, err := os.Stat(fluxdBin); err != nil {
		t.Skipf("skipping live fluxd test (%s not built)", fluxdBin)
	}

	grpcPort := freePort(t)
	httpPort := freePort(t)
	dataDir := t.TempDir()

	cmd := exec.Command(
		fluxdBin,
		"dev",
		"--listen", fmt.Sprintf("127.0.0.1:%d", grpcPort),
		"--metrics-listen", fmt.Sprintf("127.0.0.1:%d", httpPort),
		"--data-dir", dataDir,
		"--fast-dev-nosync",
	)
	cmd.Env = append(os.Environ(), "FLUX_TELEMETRY=0", "DO_NOT_TRACK=1")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	})

	addr := fmt.Sprintf("127.0.0.1:%d", grpcPort)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	c, err := Dial(Options{
		HostPort:   addr,
		Namespace:  "default",
		Passphrase: "go-e2ee-live-passphrase",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	tq := "go-fluxtemporal-e2e-tq"
	w := worker.New(c, tq, worker.Options{})
	w.RegisterWorkflow(speculativeGoWorkflow)
	w.RegisterActivity(verifyLargeBlobActivity)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()

	// 3.5 MiB payload (> Temporal's 2 MiB limit) encrypted end-to-end with AES-256-GCM!
	blob := bytes.Repeat([]byte("FLUX-GO-CAS-64MB-"), 215_000)
	wantSum := sha256.Sum256(blob)
	wantHex := fmt.Sprintf("%x", wantSum[:8])

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        "go-e2ee-bon-1",
		TaskQueue: tq,
	}, speculativeGoWorkflow, blob)
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 60; i++ {
		resp, qErr := c.QueryWorkflow(ctx, run.GetID(), run.GetRunID(), "stage")
		if qErr == nil {
			var st string
			if resp.Get(&st) == nil && st == "barrier" {
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}

	bon, err := BestOfN[rolloutResult](
		ctx,
		c,
		run,
		8,
		func(r rolloutResult) (float64, error) { return r.Score, nil },
		WithWakeSleepingTimers(true),
	)
	if err != nil {
		t.Fatal(err)
	}
	if bon.WinnerScore != 180 {
		t.Fatalf("expected WinnerScore=180 (branch 8), got %v", bon.WinnerScore)
	}
	if !strings.EqualFold(bon.WinnerResult.Hash, wantHex) {
		t.Fatalf("3.5 MiB E2EE CAS hash mismatch: got %s want %s", bon.WinnerResult.Hash, wantHex)
	}
	if bon.PrunedCount < 7 {
		t.Fatalf("expected >=7 pruned branches, got %d", bon.PrunedCount)
	}
}
