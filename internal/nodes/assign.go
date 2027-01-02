package nodes

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

var (
	// ErrNodeLost: the node has not reported within the node timeout, or is
	// not, or no longer, one of this controller's.
	ErrNodeLost = errors.New("node lost")
	// ErrJobMissing: the node acted on the job's desired state and yet does
	// not have it, e.g. because its data directory was deleted.
	ErrJobMissing = errors.New("the node no longer has the job")
	// ErrNotReported: the node has not acted on the job's desired state yet.
	ErrNotReported = errors.New("not reported yet")
)

// Workers returns the configured nodes, so no rented ones, that ran jobs when they last reported,
// having a runtime and a GPU, and those among them that can be given a job
// now: they are online, available and hold their desired-state stream. Both are sorted by
// name.
func (h *Handler) Workers() (known, ready []Record, err error) {
	recs, err := h.reg.List()
	if err != nil {
		return nil, nil, err
	}
	now := h.now()
	for _, rec := range recs {
		if h.tokens[rec.Name] == nil || rec.Runtime == "" || len(rec.GPUs) == 0 {
			continue
		}
		known = append(known, rec)
		if h.status(rec, now) == StatusOnline && rec.Unavailable == "" && h.streaming(rec.Name) {
			ready = append(ready, rec)
		}
	}
	return known, ready, nil
}

// All returns every configured node, sorted by name. One that never reported
// has only its name.
func (h *Handler) All() ([]Record, error) {
	recs, err := h.reg.List()
	if err != nil {
		return nil, err
	}
	recs = slices.DeleteFunc(recs, func(r Record) bool { return h.tokens[r.Name] == nil })
	for name := range h.tokens {
		if !slices.ContainsFunc(recs, func(r Record) bool { return r.Name == name }) {
			recs = append(recs, Record{Name: name})
		}
	}
	slices.SortFunc(recs, func(a, b Record) int { return strings.Compare(a.Name, b.Name) })
	return recs, nil
}

// Lost reports whether name's jobs must be given up. Nodes get a full node
// timeout to report after a controller restart.
func (h *Handler) Lost(name string) bool {
	token, err := h.tokenOf(name)
	if err != nil {
		h.log.Error("look up node token", "node", name, "err", err)
		return false
	}
	if token == nil {
		return true
	}
	rec, ok, err := h.reg.Get(name)
	if err != nil {
		h.log.Error("read node", "node", name, "err", err)
		return false
	}
	now := h.now()
	return now.Sub(h.started) > h.timeout && (!ok || h.status(rec, now) != StatusOnline)
}

// Volatile reports whether name last registered as a volatile node, and why it
// can have no jobs now, if so. Reports from before a controller restart say
// nothing about now.
func (h *Handler) Volatile(name string) (volatile bool, unavailable string) {
	rec, ok, err := h.reg.Get(name)
	if err != nil {
		h.log.Error("read node", "node", name, "err", err)
	}
	if !ok {
		return false, ""
	}
	if rec.LastSeen.Before(h.started) {
		return rec.Volatile, ""
	}
	return rec.Volatile, rec.Unavailable
}

// SetJob adds j to what name should be running, in place of any other attempt
// of the same job, and returns the desired revision that has it. A rented node
// takes only the job it was added for.
func (h *Handler) SetJob(name string, j DesiredJob) (revision int64, err error) {
	if own, rented := jobOf(name); rented && j.ID != own {
		return 0, fmt.Errorf("node %s is rented for another job than %s", name, j.ID)
	}
	return h.editDesired(name, func(jobs []DesiredJob) []DesiredJob {
		if i := slices.IndexFunc(jobs, func(o DesiredJob) bool { return o.ID == j.ID }); i >= 0 {
			jobs[i] = j
			return jobs
		}
		return append(jobs, j)
	})
}

// KeepJobs drops the jobs keep rejects from what name should be running. The
// node then stops them and deletes their containers and files.
func (h *Handler) KeepJobs(name string, keep func(id string) bool) error {
	_, err := h.editDesired(name, func(jobs []DesiredJob) []DesiredJob {
		return slices.DeleteFunc(jobs, func(j DesiredJob) bool { return !keep(j.ID) })
	})
	return err
}

// Job returns what name last reported about a job attempt that is in its
// desired state since revision.
func (h *Handler) Job(name, id string, attempt int, revision int64) (JobStatus, error) {
	if h.Lost(name) {
		return JobStatus{}, ErrNodeLost
	}
	rec, ok, err := h.reg.Get(name)
	if err != nil {
		return JobStatus{}, err
	}
	if !ok {
		return JobStatus{}, ErrNotReported
	}
	missing := rec.DesiredRevision >= revision
	for _, st := range rec.Jobs {
		if st.ID == id {
			if st.Attempt == attempt {
				return st, nil
			}
			missing = false // the previous attempt is being removed
		}
	}
	if missing {
		return JobStatus{}, ErrJobMissing
	}
	return JobStatus{}, ErrNotReported
}

// WatchReports receives after every report from name until stop is called.
func (h *Handler) WatchReports(name string) (reports <-chan struct{}, stop func()) {
	return h.subscribe(h.watchers, name)
}
