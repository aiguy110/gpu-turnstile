package nodes

import (
	"bytes"
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/blobs"
)

// IsNodeToken reports whether token belongs to a configured node.
func (h *Handler) IsNodeToken(token string) bool {
	found := 0
	for _, want := range h.tokens {
		found |= subtle.ConstantTimeCompare([]byte(token), want)
	}
	return found == 1
}

// errInterrupted: the controller could not be reached or the transfer was cut;
// it can go on from where it stopped.
var errInterrupted = errors.New("transfer interrupted")

// fetchBlob appends the rest of a blob to w, from w.Size() on.
func (s *Results) fetchBlob(ctx context.Context, digest string, w *blobs.Writer) error {
	u := strings.TrimRight(s.Controller, "/") + "/blobs/sha256/" + strings.TrimPrefix(digest, blobs.Prefix)
	return s.get(ctx, u, w.Size(), func(body io.Reader) error { _, err := io.Copy(w, body); return err })
}

// get has read consume what the controller serves at u, from byte from on. Its
// error is errInterrupted when another try may work.
func (s *Results) get(ctx context.Context, u string, from int64, read func(io.Reader) error) error {
	// A dead connection may never say so.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stalled := time.AfterFunc(watchIdle, cancel)
	defer stalled.Stop()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+s.Token)
	want := http.StatusOK
	if from > 0 {
		req.Header.Set("Range", "bytes="+strconv.FormatInt(from, 10)+"-")
		want = http.StatusPartialContent
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %v", errInterrupted, err)
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case want:
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout: // from a proxy
		return fmt.Errorf("%w: controller replied %s", errInterrupted, resp.Status)
	default:
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		return fmt.Errorf("controller replied %s: %s", resp.Status, bytes.TrimSpace(msg))
	}
	return read(readerFunc(func(p []byte) (int, error) {
		n, err := resp.Body.Read(p)
		stalled.Reset(watchIdle)
		if err != nil && err != io.EOF {
			err = fmt.Errorf("%w: %v", errInterrupted, err)
		}
		return n, err
	}))
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// TakesInputs reports whether the node can run jobs with inputs.
func (r *Reconciler) TakesInputs() bool { return r.cfg.Blobs != nil && r.cfg.Results != nil }

// fetchInputs makes the node have every input of the job.
func (u *runner) fetchInputs(ctx context.Context) error {
	for _, in := range u.job.Inputs {
		if err := u.r.fetchInput(ctx, in.Digest); err != nil {
			return fmt.Errorf("input %s: %w", in.Digest, err)
		}
	}
	return nil
}

// fetchInput fetches a blob unless the node has it. One fetch at a time, so
// that jobs sharing an input fetch it once. It keeps trying while the
// controller is away.
func (r *Reconciler) fetchInput(ctx context.Context, digest string) error {
	if !r.TakesInputs() || !blobs.ValidDigest(digest) {
		return errors.New("not supported by this node")
	}
	select {
	case r.fetching <- struct{}{}:
		defer func() { <-r.fetching }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if ok, err := r.cfg.Blobs.Use(digest); ok || err != nil {
		return err
	}
	w, err := r.cfg.Blobs.Create()
	if err != nil {
		return err
	}
	defer w.Close()
	began := time.Now()
	for {
		err := r.cfg.Results.fetchBlob(ctx, digest, w)
		if err == nil {
			break
		}
		if ctx.Err() != nil || !errors.Is(err, errInterrupted) {
			return err
		}
		r.cfg.Log.Warn("fetch job input", "digest", digest, "received", w.Size(), "err", err, "retry_in", r.retry)
		if err := sleepCtx(ctx, r.retry); err != nil {
			return err
		}
	}
	if _, err := w.Commit(digest); err != nil {
		return err
	}
	r.cfg.Log.Info("job input fetched", "digest", digest, "size", w.Size(), "took", time.Since(began).Round(time.Millisecond))
	return nil
}

// sweepInputs deletes inputs no job has used for a while, now and then.
func (r *Reconciler) sweepInputs(ctx context.Context) {
	if r.cfg.Blobs == nil {
		return
	}
	for {
		used := make(map[string]bool)
		r.mu.Lock()
		for _, u := range r.runners {
			for _, in := range u.job.Inputs {
				used[in.Digest] = true
			}
		}
		r.mu.Unlock()
		n, err := r.cfg.Blobs.Sweep(time.Now().Add(-blobs.Retention), func(d string) bool { return used[d] })
		if err != nil {
			r.cfg.Log.Warn("delete unused job inputs", "dir", filepath.Dir(r.cfg.Blobs.Path("")), "err", err)
		}
		if n > 0 {
			r.cfg.Log.Info("deleted unused job inputs", "count", n)
		}
		if sleepCtx(ctx, blobs.SweepInterval) != nil {
			return
		}
	}
}
