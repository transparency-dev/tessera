// Copyright 2026 The Tessera authors. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// hammer is a tool to load test a Tessera MTC log.
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"crypto/sha256"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/json"

	"github.com/transparency-dev/formats/note"
	"github.com/transparency-dev/tessera/client"
	"github.com/transparency-dev/tessera/cmd/mtc/log"
	"github.com/transparency-dev/tessera/internal/hammer/loadtest"

	"log/slog"
)

func init() {
	flag.Var(&logURL, "log_url", "Log storage root URL (can be specified multiple times), e.g. https://log.server/and/path/")
	flag.Var(&writeLogURL, "write_log_url", "Root URL for writing to a log (can be specified multiple times), e.g. https://log.server/and/path/ (optional, defaults to log_url)")
}

const (
	oidPrefix = "oid/1.3.6.1.4.1."
)

var (
	oidPublicKeyMLDSA44 = asn1.ObjectIdentifier{2, 16, 840, 1, 101, 3, 4, 3, 17}
)

var (
	logURL      multiStringFlag
	writeLogURL multiStringFlag

	logPubKey = flag.String("log_public_key", os.Getenv("TILES_LOG_PUBLIC_KEY"), "Public key for the log. This is defaulted to the environment variable TILES_LOG_PUBLIC_KEY")

	maxReadOpsPerSecond = flag.Int("max_read_ops", 20, "The maximum number of read operations per second")
	numReadersRandom    = flag.Int("num_readers_random", 4, "The number of readers looking for random leaves")
	numReadersFull      = flag.Int("num_readers_full", 4, "The number of readers downloading the whole log")

	maxWriteOpsPerSecond = flag.Int("max_write_ops", 0, "The maximum number of write operations per second")
	numWriters           = flag.Int("num_writers", 0, "The number of independent write tasks to run")

	caID         = flag.String("ca_id", "32473.106", "The CA ID (e.g. 32473.106)")
	logNumber    = flag.Uint64("log_number", 1, "The issuance log number (strictly positive)")
	certLifetime = flag.Duration("cert_lifetime", 24*time.Hour, "Validity duration for generated certificates")

	leafWriteGoal = flag.Int64("leaf_write_goal", 0, "Exit after writing this number of leaves, or 0 to keep going indefinitely")
	maxRunTime    = flag.Duration("max_runtime", 0, "Fail after this amount of time has passed, or 0 to keep going indefinitely")
	exitOnError   = flag.Bool("exit_on_error", false, "Fail on the first read or write error, other than pushback from the log")

	showUI = flag.Bool("show_ui", true, "Set to false to disable the text-based UI")

	bearerToken      = flag.String("bearer_token", "", "The bearer token for auth. For GCP this is the result of `gcloud auth print-access-token`")
	bearerTokenWrite = flag.String("bearer_token_write", "", "The bearer token for auth to write. For GCP this is the result of `gcloud auth print-identity-token`. If unset will default to --bearer_token.")

	httpTimeout = flag.Duration("http_timeout", 30*time.Second, "Timeout for HTTP requests")
	forceHTTP2  = flag.Bool("force_http2", false, "Use HTTP/2 connections *only*")
	slogLevel   = flag.Int("slog_level", 0, "The cut-off threshold for structured logging. Default is 0 (INFO). See https://pkg.go.dev/log/slog#Level for other levels.")

	hc *http.Client
)

func main() {
	flag.Parse()
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.Level(*slogLevel)})))

	t := &http.Transport{
		MaxIdleConns:        *numWriters + *numReadersFull + *numReadersRandom,
		MaxIdleConnsPerHost: *numWriters + *numReadersFull + *numReadersRandom,
		DisableKeepAlives:   false,
	}
	if *forceHTTP2 {
		p := http.Protocols{}
		p.SetHTTP1(false)
		p.SetHTTP2(true)
		p.SetUnencryptedHTTP2(true)
		t.Protocols = &p
	}
	hc = &http.Client{
		Transport: t,
		Timeout:   *httpTimeout,
	}

	// If bearerTokenWrite is unset, default it to whatever bearerToken has (which may too be unset).
	if *bearerTokenWrite == "" {
		*bearerTokenWrite = *bearerToken
	}

	ctx, cancel := context.WithCancelCause(context.Background())

	logSigV, err := note.NewVerifierForCosignatureV1(*logPubKey)
	if err != nil {
		slog.ErrorContext(context.Background(), "failed to create verifier", slog.Any("error", err))
		os.Exit(1)
	}

	r := mustCreateReaders(ctx, logURL)
	if len(writeLogURL) == 0 {
		writeLogURL = logURL
	}
	w := mustCreateWriters(ctx, writeLogURL)

	var cpRaw []byte
	cons := client.UnilateralConsensus(r.ReadCheckpoint)
	originName := fmt.Sprintf("%s%s.0.%d", oidPrefix, *caID, *logNumber)
	tracker, err := client.NewLogStateTracker(ctx, r.ReadTile, cpRaw, logSigV, originName, cons)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to create LogStateTracker", slog.Any("error", err))
		os.Exit(1)
	}
	// Fetch initial state of log
	_, _, _, err = tracker.Update(ctx)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to get initial state of the log", slog.Any("error", err))
		os.Exit(1)
	}

	ha := loadtest.NewHammerAnalyser(func() uint64 { return tracker.Latest().Size })
	if *exitOnError {
		ha.OnError = cancel
	}
	ha.Run(ctx)

	gen := newLeafGenerator(tracker.Latest().Size, *caID, *certLifetime)
	opts := loadtest.HammerOpts{
		MaxReadOpsPerSecond:  *maxReadOpsPerSecond,
		MaxWriteOpsPerSecond: *maxWriteOpsPerSecond,
		NumReadersRandom:     *numReadersRandom,
		NumReadersFull:       *numReadersFull,
		NumWriters:           *numWriters,
	}
	hammer := loadtest.NewHammer(tracker, r.ReadEntryBundle, w, gen, ha.SeqLeafChan, ha.ErrChan, opts)

	if *leafWriteGoal > 0 {
		go func() {
			startTime := time.Now()
			goal := tracker.Latest().Size + uint64(*leafWriteGoal)
			slog.InfoContext(ctx, "Waiting for target tree size", slog.Uint64("size", goal))
			tick := time.NewTicker(1 * time.Second)
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
					if tracker.Latest().Size >= goal {
						elapsed := time.Since(startTime)
						slog.InfoContext(ctx, "Reached tree size goal; exiting", slog.Uint64("size", goal), slog.Duration("elapsed", elapsed))
						cancel(nil)
						return
					}
				}
			}
		}()
	}
	if *maxRunTime > 0 {
		go func() {
			slog.InfoContext(ctx, "Configured max runtime", slog.Duration("duration", *maxRunTime))
			for {
				select {
				case <-ctx.Done():
					return
				case <-time.After(*maxRunTime):
					slog.InfoContext(ctx, "Max runtime reached; exiting")
					cancel(fmt.Errorf("max runtime of %v reached", *maxRunTime))
					return
				}
			}
		}()
	}
	hammer.Run(ctx)

	if *showUI {
		c := loadtest.NewController(hammer, ha)
		c.Run(ctx)
	} else {
		<-ctx.Done()
	}
	// Stop the run if the UI was closed, and let the analyser log what it still holds.
	cancel(nil)
	ha.Wait()
	if err := context.Cause(ctx); err != context.Canceled {
		slog.ErrorContext(ctx, "Exiting with an error", slog.Any("error", err))
		os.Exit(1)
	}
}

// newLeafGenerator returns a function that generates values to append to an MTC log.
// The generator can be used by concurrent threads.
func newLeafGenerator(startSize uint64, caID string, certLifetime time.Duration) func() []byte {
	issuer := pkix.Name{
		CommonName: caID,
	}
	issuerDER, err := asn1.Marshal(issuer.ToRDNSequence())
	if err != nil {
		slog.ErrorContext(context.Background(), "Failed to marshal issuer RDN sequence", slog.Any("error", err))
		os.Exit(1)
	}

	type validity struct {
		NotBefore time.Time `asn1:"utc"`
		NotAfter  time.Time `asn1:"utc"`
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	valDER, err := asn1.Marshal(validity{
		NotBefore: now,
		NotAfter:  now.Add(certLifetime),
	})
	if err != nil {
		slog.ErrorContext(context.Background(), "Failed to marshal validity sequence", slog.Any("error", err))
		os.Exit(1)
	}

	type algorithmIdentifier struct {
		Algorithm asn1.ObjectIdentifier
	}
	spkiAlgDER, err := asn1.Marshal(algorithmIdentifier{
		Algorithm: oidPublicKeyMLDSA44,
	})
	if err != nil {
		slog.ErrorContext(context.Background(), "Failed to marshal subjectPublicKeyAlgorithm", slog.Any("error", err))
		os.Exit(1)
	}

	hash := sha256.Sum256([]byte("fake-mldsa-public-key"))

	// genLeaf MUST be deterministic given n
	genLeaf := func(n uint64) []byte {
		subject := pkix.Name{
			CommonName: fmt.Sprintf("leaf-%d.example.com", n),
		}
		subjectDER, err := asn1.Marshal(subject.ToRDNSequence())
		if err != nil {
			slog.ErrorContext(context.Background(), "Failed to marshal subject RDN sequence", slog.Any("error", err))
			return nil
		}

		entry := log.TBSCertificateLogEntry{
			Version:                   0,
			Issuer:                    issuerDER,
			Validity:                  valDER,
			Subject:                   subjectDER,
			SubjectPublicKeyAlgorithm: spkiAlgDER,
			SubjectPublicKeyInfoHash:  hash[:],
		}

		jsonBytes, err := json.Marshal(entry)
		if err != nil {
			slog.ErrorContext(context.Background(), "Failed to marshal TBSCertificateLogEntry JSON", slog.Any("error", err))
			return nil
		}
		return jsonBytes
	}

	var size atomic.Uint64
	size.Store(startSize)
	return func() []byte {
		return genLeaf(size.Add(1) - 1)
	}
}

func mustCreateReaders(ctx context.Context, us []string) loadtest.LogReader {
	r := []loadtest.LogReader{}
	for _, u := range us {
		if !strings.HasSuffix(u, "/") {
			u += "/"
		}
		rURL, err := url.Parse(u)
		if err != nil {
			slog.ErrorContext(ctx, "Invalid log reader URL", slog.String("u", u), slog.Any("error", err))
			os.Exit(1)
		}

		switch rURL.Scheme {
		case "http", "https":
			c, err := client.NewHTTPFetcher(rURL, hc)
			if err != nil {
				slog.ErrorContext(ctx, "Failed to create HTTP fetcher", slog.String("u", u), slog.Any("error", err))
				os.Exit(1)
			}
			if *bearerToken != "" {
				c.SetAuthorizationHeader(fmt.Sprintf("Bearer %s", *bearerToken))
			}
			r = append(r, c)
		case "file":
			r = append(r, client.FileFetcher{Root: rURL.Path})
		default:
			slog.ErrorContext(ctx, "Unsupported scheme on log URL", slog.String("scheme", rURL.Scheme))
			os.Exit(1)
		}
	}
	return loadtest.NewRoundRobinReader(r)
}

func mustCreateWriters(ctx context.Context, us []string) loadtest.LeafWriter {
	w := []loadtest.LeafWriter{}
	for _, u := range us {
		if !strings.HasSuffix(u, "/") {
			u += "/"
		}
		u += "add-tbs"
		wURL, err := url.Parse(u)
		if err != nil {
			slog.ErrorContext(ctx, "Invalid log writer URL", slog.String("u", u), slog.Any("error", err))
			os.Exit(1)
		}
		w = append(w, httpWriter(ctx, wURL, hc, *bearerTokenWrite))
	}
	return loadtest.NewRoundRobinWriter(w)
}

func httpWriter(ctx context.Context, u *url.URL, hc *http.Client, bearerToken string) loadtest.LeafWriter {
	cTrace := &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			slog.InfoContext(ctx, "connection established", slog.Any("info", info))
		},
	}
	return func(ctx context.Context, newLeaf []byte) (uint64, error) {
		req, err := http.NewRequest(http.MethodPost, u.String(), bytes.NewReader(newLeaf))
		if err != nil {
			return 0, fmt.Errorf("failed to create request: %v", err)
		}
		if bearerToken != "" {
			req.Header.Add("Authorization", fmt.Sprintf("Bearer %s", bearerToken))
		}
		reqCtx := req.Context()
		if slog.Default().Enabled(ctx, slog.LevelDebug) {
			reqCtx = httptrace.WithClientTrace(req.Context(), cTrace)
		}
		resp, err := hc.Do(req.WithContext(reqCtx))
		if err != nil {
			return 0, fmt.Errorf("failed to write leaf: %v", err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return 0, fmt.Errorf("failed to read body: %v", err)
		}
		switch resp.StatusCode {
		case http.StatusOK, http.StatusCreated:
			if resp.Request.Method != http.MethodPost {
				return 0, fmt.Errorf("write leaf was redirected to %s", resp.Request.URL)
			}
			// Continue below
		case http.StatusServiceUnavailable, http.StatusBadGateway, http.StatusGatewayTimeout, http.StatusTooManyRequests:
			// These status codes may indicate a delay before retrying, so handle that here:
			time.Sleep(retryDelay(resp.Header.Get("Retry-After"), time.Second))

			return 0, fmt.Errorf("log not available. Status code: %d. Body: %q %w", resp.StatusCode, body, loadtest.ErrRetry)
		default:
			return 0, fmt.Errorf("write leaf was not OK. Status code: %d. Body: %q", resp.StatusCode, body)
		}
		var rsp log.AddTBSRsp
		if err := json.Unmarshal(body, &rsp); err != nil {
			return 0, fmt.Errorf("write leaf failed to parse response JSON: %w. Body: %q", err, body)
		}
		return rsp.Index, nil
	}
}

func retryDelay(retryAfter string, defaultDur time.Duration) time.Duration {
	if retryAfter == "" {
		return defaultDur
	}
	d, err := time.Parse(http.TimeFormat, retryAfter)
	if err == nil {
		return time.Until(d)
	}
	s, err := strconv.Atoi(retryAfter)
	if err == nil {
		return time.Duration(s) * time.Second
	}
	return defaultDur
}

// multiStringFlag allows a flag to be specified multiple times on the command
// line, and stores all of these values.
type multiStringFlag []string

func (ms *multiStringFlag) String() string {
	return strings.Join(*ms, ",")
}

func (ms *multiStringFlag) Set(w string) error {
	*ms = append(*ms, w)
	return nil
}
