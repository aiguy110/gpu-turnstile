package nodes

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// Jobs share a node's GPU when its queue on the controller knows how much of
// its memory is free. Only when that matters does the controller ask, over the
// node's desired-state stream (event "gpu_memory", a sampleRequest), so that an
// idle GPU can suspend. The node answers with
//
//	PUT /nodes/{name}/gpu-memory/{id}   a sampleReply
//
// 410 means that nobody waits for that answer any more.

// GPUProbe measures the node's GPU. Implemented by node.NvidiaSMI.
type GPUProbe interface {
	node.VRAMProbe
	// DeviceMemory returns the GPU's total and used memory in MiB.
	DeviceMemory(ctx context.Context) (total, used int, err error)
}

type sampleRequest struct {
	ID int64 `json:"id"`
}

type sampleReply struct {
	types.GPUMemory
	Error string `json:"error,omitempty"`
}

// pendingSample is a sampleRequest the node called node has yet to answer.
type pendingSample struct {
	node  string
	reply chan sampleReply // receives once
}

// GPU samples the memory of the GPU of the node called name, by asking it.
func (h *Handler) GPU(name string) types.GPUMemoryProbe { return remoteGPU{h, name} }

type remoteGPU struct {
	h    *Handler
	name string
}

func (g remoteGPU) GPUMemory(ctx context.Context) (types.GPUMemory, error) {
	h := g.h
	rec, ok, err := h.reg.Get(g.name)
	switch {
	case err != nil:
		return types.GPUMemory{}, err
	case !ok || h.status(rec, h.now()) != StatusOnline:
		return types.GPUMemory{}, fmt.Errorf("node %s is not online", g.name)
	case !rec.SharesGPU:
		return types.GPUMemory{}, fmt.Errorf("node %s does not measure GPU memory", g.name)
	case len(rec.GPUs) != 1:
		return types.GPUMemory{}, fmt.Errorf("node %s has %d GPUs; jobs share only a single one", g.name, len(rec.GPUs))
	}
	p := &pendingSample{node: g.name, reply: make(chan sampleReply, 1)}
	h.mu.Lock()
	h.lastID++
	id := h.lastID
	h.samples[id] = p
	h.mu.Unlock()
	h.wake(h.streams, g.name)
	select {
	case r := <-p.reply:
		if r.Error != "" {
			return types.GPUMemory{}, fmt.Errorf("node %s: %s", g.name, r.Error)
		}
		return r.GPUMemory, nil
	case <-ctx.Done():
		h.takeSample(g.name, id)
		return types.GPUMemory{}, fmt.Errorf("node %s sent no GPU memory sample: %w", g.name, ctx.Err())
	}
}

// takeSample removes and returns a request that name has yet to answer, nil if
// there is none.
func (h *Handler) takeSample(name string, id int64) *pendingSample {
	h.mu.Lock()
	defer h.mu.Unlock()
	p := h.samples[id]
	if p == nil || p.node != name {
		return nil
	}
	delete(h.samples, id)
	return p
}

// samplesAfter returns the ID of the newest request above last that name has
// yet to answer, 0 if there is none. A queue has one at a time.
func (h *Handler) samplesAfter(name string, last int64) (newest int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for id, p := range h.samples {
		if p.node == name && id > last {
			newest = max(newest, id)
		}
	}
	return newest
}

func (h *Handler) handleSample(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if !h.authorized(name, r) {
		writeError(w, http.StatusUnauthorized, "unknown node or wrong node token")
		return
	}
	var reply sampleReply
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&reply)
	if err == nil && reply.Error == "" && reply.TotalMB <= 0 {
		err = errors.New("total_mb must be positive")
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, "decode GPU memory sample: "+err.Error())
		return
	}
	id, _ := strconv.ParseInt(r.PathValue("id"), 10, 64)
	p := h.takeSample(name, id)
	if p == nil {
		writeError(w, http.StatusGone, "nobody waits for this sample")
		return
	}
	p.reply <- reply
	writeJSON(w, http.StatusOK, struct{}{})
}

// SharesGPU reports whether the node can tell the controller how much GPU
// memory is free, without which jobs run there one at a time.
func (r *Reconciler) SharesGPU() bool { return r.cfg.VRAM != nil && r.cfg.Results != nil }

// SendGPUMemory answers the controller's request id for a sample.
func (r *Reconciler) SendGPUMemory(ctx context.Context, id int64) {
	if !r.SharesGPU() {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	var reply sampleReply
	m, err := r.gpuMemory(ctx)
	if err != nil {
		reply.Error = err.Error()
	}
	reply.GPUMemory = m
	if err := r.sendSample(ctx, id, reply); err != nil && !errors.Is(ctx.Err(), context.Canceled) {
		r.cfg.Log.Warn("send GPU memory sample", "err", err)
	}
}

func (r *Reconciler) sendSample(ctx context.Context, id int64, reply sampleReply) error {
	body, err := json.Marshal(reply)
	if err != nil {
		return err
	}
	s := r.cfg.Results
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, nodeURL(s.Controller, s.Name)+"/gpu-memory/"+strconv.FormatInt(id, 10), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+s.Token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusGone {
		return fmt.Errorf("controller replied %s: %s", resp.Status, bytes.TrimSpace(raw))
	}
	return nil
}

// gpuMemory samples the GPU. Only the containers of jobs that the node should
// have count as job containers: the controller budgets those by their limits.
// Anything else, such as a job being removed, is memory that is taken. The
// containers are read first, so what they allocate meanwhile counts as taken
// too.
func (r *Reconciler) gpuMemory(ctx context.Context) (m types.GPUMemory, err error) {
	usage, err := r.cfg.VRAM.ContainerVRAM(ctx)
	if err != nil {
		return m, err
	}
	m.TotalMB, m.UsedMB, err = r.cfg.VRAM.DeviceMemory(ctx)
	if err != nil {
		return m, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, u := range r.runners {
		if !closed(u.drop) && u.st.ContainerID != "" {
			m.ContainerMB += usage[u.st.ContainerID]
		}
	}
	return m, nil
}

// containerVRAM is the GPU memory use per container for enforcing limits. The
// jobs of the node share a sample.
func (r *Reconciler) containerVRAM(ctx context.Context) (map[string]int, error) {
	r.usageMu.Lock()
	defer r.usageMu.Unlock()
	if time.Since(r.usageAt) < r.cfg.VRAMInterval/2 {
		return r.usage, nil
	}
	usage, err := r.cfg.VRAM.ContainerVRAM(ctx)
	if err != nil {
		return nil, err
	}
	r.usage, r.usageAt = usage, time.Now()
	return usage, nil
}
