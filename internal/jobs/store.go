package jobs

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	_ "modernc.org/sqlite"

	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// State is a job's lifecycle position.
type State string

const (
	// StatePending: accepted; the image is being pulled and pinned.
	StatePending State = "pending"
	// StateQueued: waiting in the GPU queue.
	StateQueued State = "queued"
	// StateRunning: the container is running and holds the GPU.
	StateRunning   State = "running"
	StateSucceeded State = "succeeded"
	StateFailed    State = "failed"
	StateCancelled State = "cancelled"
	// StateTimedOut: stopped at time.max_s.
	StateTimedOut State = "timed_out"
)

// Terminal reports whether the job has finished.
func (s State) Terminal() bool {
	switch s {
	case StateSucceeded, StateFailed, StateCancelled, StateTimedOut:
		return true
	}
	return false
}

// ReasonCode classifies why a job reached its terminal state, so clients can
// branch on it; Reason carries the human-readable detail.
type ReasonCode string

const (
	// ReasonExited: the container exited on its own; see ExitCode.
	ReasonExited ReasonCode = "exited"
	// ReasonMaxS: stopped at time.max_s.
	ReasonMaxS ReasonCode = "max_s"
	// ReasonCancelled: cancelled by its owner.
	ReasonCancelled ReasonCode = "cancelled"
	// ReasonVRAMExceeded: killed for using more GPU memory than
	// resources.vram_mb (plus the node's tolerance).
	ReasonVRAMExceeded ReasonCode = "vram_exceeded"
	// ReasonImage: the image could not be pulled or resolved.
	ReasonImage ReasonCode = "image"
	// ReasonStart: the container could not be created or started.
	ReasonStart ReasonCode = "start"
	// ReasonRuntime: the container runtime failed while the job ran, or the
	// container disappeared.
	ReasonRuntime ReasonCode = "runtime"
	// ReasonMaxWaitExceeded: on_miss is "fail" and the job had not started
	// within max_wait.
	ReasonMaxWaitExceeded ReasonCode = "max_wait_exceeded"
	// ReasonNoCompatibleGPU: while the job waited, the last machine that met
	// its GPU requirements went away or was changed.
	ReasonNoCompatibleGPU ReasonCode = "no_compatible_gpu"
	// ReasonIdle: a service stopped after time.max_idle_s without traffic.
	// It finishes as succeeded and is never retried.
	ReasonIdle ReasonCode = "idle"
	// ReasonEvicted: a model job stopped while idle because another waiter
	// needed the GPU. It finishes as succeeded and is never retried; the next
	// request for the model starts a new one.
	ReasonEvicted ReasonCode = "evicted"
)

// Job is the durable record of one submitted job.
type Job struct {
	ID       string         `json:"id"`
	Owner    string         `json:"owner"`
	Priority types.Priority `json:"priority"`
	Spec     Spec           `json:"spec"`
	// Model is the model block of the named spec the job was submitted from,
	// as it was at submission: the job serves that model through /v1.
	Model *Model `json:"model,omitempty"`
	// ImageRef is the content-pinned image the container runs.
	ImageRef    string     `json:"image_ref,omitempty"`
	State       State      `json:"state"`
	ReasonCode  ReasonCode `json:"reason_code,omitempty"`
	Reason      string     `json:"reason,omitempty"`
	ExitCode    *int       `json:"exit_code,omitempty"`
	ContainerID string     `json:"container_id,omitempty"`
	// Node is the cluster node the job runs, ran or will run again on; empty
	// for the controller's own machine.
	Node string `json:"node,omitempty"`
	// Placed is set when the job must run again where it ran before, because
	// its output and checkpoint files are there.
	Placed bool `json:"placed,omitempty"`
	// FilesHere is set once the controller has the output and checkpoint files
	// of an attempt on a volatile node, for the next one to start from.
	FilesHere bool `json:"files_here,omitempty"`
	// LocalImage is set when the image exists only on the controller's machine.
	LocalImage bool `json:"local_image,omitempty"`
	// Stopping says why the running job was told to stop, while it is on a node.
	Stopping string `json:"stopping,omitempty"`
	// PeakVRAMMB is the most GPU memory the container was seen using
	// (sampled; includes the CUDA context).
	PeakVRAMMB int `json:"peak_vram_mb,omitempty"`
	// Attempt is the 1-based run of the job: it grows with every retry and
	// every preemption.
	Attempt int `json:"attempt,omitempty"`
	// Preemptions counts how often the job was stopped and requeued for a
	// higher-priority waiter, or because its node became unavailable; they do not use up Spec.Retries.
	Preemptions int `json:"preemptions,omitempty"`
	// ExpectedSLearned is set when Spec.Time.ExpectedS was filled from the
	// image's learned runtime rather than given by the submitter.
	ExpectedSLearned bool      `json:"expected_s_learned,omitempty"`
	CreatedAt        time.Time `json:"created_at"`
	StartedAt        time.Time `json:"started_at,omitzero"`
	// Deadline is StartedAt + time.max_s.
	Deadline time.Time `json:"deadline,omitzero"`
	// ReadyAt is when the current attempt's ports first passed the ready
	// check.
	ReadyAt time.Time `json:"ready_at,omitzero"`
	// Endpoints maps each port name to the address ("127.0.0.1:40123") it is
	// reachable on, while the job runs and is ready.
	Endpoints map[string]string `json:"endpoints,omitempty"`
	// lastEndpoints are the newest attempt's endpoints. Only the job's driver
	// has them; a controller restart between two attempts forgets them.
	lastEndpoints map[string]string
	FinishedAt    time.Time `json:"finished_at,omitzero"`
	// StartBy is CreatedAt + spec.max_wait (derived, not stored).
	StartBy time.Time `json:"start_by,omitzero"`
	// Queue is the job's place in the GPU queue while it waits (live, not
	// stored): position and est_start_at.
	Queue *types.TicketStatus `json:"queue,omitempty"`
	// Learned is what succeeded runs of the job's image have shown (live,
	// not stored; GET /jobs/{id} only).
	Learned *ImageStats `json:"learned,omitempty"`
}

func (j Job) startBy() time.Time {
	return j.CreatedAt.Add(time.Duration(j.Spec.MaxWait) * time.Second)
}

// mayRerun reports whether the job can run more than once (retries or
// preemption), so its logs separate attempts.
func (j Job) mayRerun() bool {
	return j.Spec.Retries > 0 || j.Spec.Preemption.Mode != PreemptNone || j.Attempt > 1
}

// retriesUsed is how many of Spec.Retries the job has spent: every attempt
// after the first that was not caused by a preemption.
func (j Job) retriesUsed() int { return max(0, j.Attempt-1-j.Preemptions) }

// ImageStatsWindow is how many of an image's most recent succeeded runs its
// learned stats cover.
const ImageStatsWindow = 20

// ImageStats is learned from an image's succeeded runs (the image as
// submitted, not its digest). VRAM and runtime cover the last
// ImageStatsWindow runs.
type ImageStats struct {
	Image string `json:"image,omitempty"`
	// Runs counts every succeeded run recorded.
	Runs int `json:"runs"`
	// PeakVRAMMB is the highest peak_vram_mb seen (0 when VRAM was not
	// sampled).
	PeakVRAMMB  int     `json:"peak_vram_mb"`
	RuntimeP50S float64 `json:"runtime_p50_s"`
	RuntimeMaxS float64 `json:"runtime_max_s"`
	// SuggestedVRAMMB is PeakVRAMMB plus 20% headroom, a starting point for
	// resources.vram_mb (which is never set automatically: it is a limit).
	SuggestedVRAMMB int       `json:"suggested_vram_mb,omitempty"`
	LastRunAt       time.Time `json:"last_run_at"`
}

// Event is one entry in a job's event log. The terminal event carries the
// job's ReasonCode.
type Event struct {
	Seq        int64      `json:"seq"`
	JobID      string     `json:"job_id"`
	At         time.Time  `json:"at"`
	State      State      `json:"state"`
	ReasonCode ReasonCode `json:"reason_code,omitempty"`
	Message    string     `json:"message,omitempty"`
}

// Store persists jobs and their events. The controller is its only writer.
// It is an interface so a replicated store can replace SQLite later.
type Store interface {
	// Create inserts j unless the owner already has a job with the same
	// non-empty idempotency key; then it returns that job and created=false.
	Create(j Job) (stored Job, created bool, err error)
	Get(id string) (Job, bool, error)
	// List returns the most recent jobs, newest first.
	List(limit int) ([]Job, error)
	Update(j Job) error
	AppendEvent(e Event) (Event, error)
	// Events returns the job's events with Seq > after, oldest first.
	Events(jobID string, after int64) ([]Event, error)
	// Unfinished returns every job not in a terminal state, oldest first.
	Unfinished() ([]Job, error)
	// ByIdempotencyKey returns the owner's job with that non-empty key.
	ByIdempotencyKey(owner, key string) (Job, bool, error)
	// RecordRun adds a succeeded run of image to its learned stats.
	RecordRun(image string, at time.Time, peakVRAMMB int, runtime time.Duration) error
	// ImageStats returns the learned stats of one image.
	ImageStats(image string) (ImageStats, bool, error)
	// AllImageStats returns the learned stats of every image, by image.
	AllImageStats() ([]ImageStats, error)
	Close() error
}

// SQLite is the Store on a local SQLite database (pure-Go driver).
type SQLite struct {
	db *sql.DB
}

var _ Store = (*SQLite)(nil)

// OpenSQLite opens (creating if needed) the job database at path.
func OpenSQLite(path string) (*SQLite, error) {
	dsn := "file:" + path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	const schema = `
CREATE TABLE IF NOT EXISTS jobs (
  id         TEXT PRIMARY KEY,
  owner      TEXT NOT NULL,
  idem_key   TEXT NOT NULL,
  state      TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  data       TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS jobs_idem ON jobs(owner, idem_key) WHERE idem_key != '';
CREATE INDEX IF NOT EXISTS jobs_created ON jobs(created_at);
CREATE TABLE IF NOT EXISTS job_events (
  seq     INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id  TEXT NOT NULL,
  at      INTEGER NOT NULL,
  state   TEXT NOT NULL,
  message TEXT NOT NULL,
  reason_code TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS job_events_job ON job_events(job_id, seq);
CREATE TABLE IF NOT EXISTS image_runs (
  seq          INTEGER PRIMARY KEY AUTOINCREMENT,
  image        TEXT NOT NULL,
  at           INTEGER NOT NULL,
  peak_vram_mb INTEGER NOT NULL,
  runtime_ms   INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS image_runs_image ON image_runs(image, seq);
`
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate job db: %w", err)
	}
	// Databases created before reason codes lack the column.
	var hasReason int
	if err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('job_events') WHERE name = 'reason_code'`).Scan(&hasReason); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate job db: %w", err)
	}
	if hasReason == 0 {
		if _, err := db.Exec(`ALTER TABLE job_events ADD COLUMN reason_code TEXT NOT NULL DEFAULT ''`); err != nil {
			db.Close()
			return nil, fmt.Errorf("migrate job db: %w", err)
		}
	}
	return &SQLite{db: db}, nil
}

func (s *SQLite) Close() error { return s.db.Close() }

func (s *SQLite) Create(j Job) (Job, bool, error) {
	data, err := json.Marshal(j)
	if err != nil {
		return Job{}, false, err
	}
	tx, err := s.db.Begin()
	if err != nil {
		return Job{}, false, err
	}
	defer tx.Rollback()
	if key := j.Spec.IdempotencyKey; key != "" {
		var existing string
		err := tx.QueryRow(`SELECT data FROM jobs WHERE owner = ? AND idem_key = ?`, j.Owner, key).Scan(&existing)
		switch {
		case err == nil:
			var prior Job
			if err := json.Unmarshal([]byte(existing), &prior); err != nil {
				return Job{}, false, err
			}
			return prior, false, nil
		case !errors.Is(err, sql.ErrNoRows):
			return Job{}, false, err
		}
	}
	if _, err := tx.Exec(`INSERT INTO jobs (id, owner, idem_key, state, created_at, data) VALUES (?, ?, ?, ?, ?, ?)`,
		j.ID, j.Owner, j.Spec.IdempotencyKey, string(j.State), j.CreatedAt.UnixNano(), string(data)); err != nil {
		return Job{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return Job{}, false, err
	}
	return j, true, nil
}

func (s *SQLite) Get(id string) (Job, bool, error) {
	var data string
	err := s.db.QueryRow(`SELECT data FROM jobs WHERE id = ?`, id).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, false, nil
	}
	if err != nil {
		return Job{}, false, err
	}
	var j Job
	if err := json.Unmarshal([]byte(data), &j); err != nil {
		return Job{}, false, err
	}
	return j, true, nil
}

func (s *SQLite) ByIdempotencyKey(owner, key string) (Job, bool, error) {
	js, err := s.query(`SELECT data FROM jobs WHERE owner = ? AND idem_key = ?`, owner, key)
	if err != nil || len(js) == 0 {
		return Job{}, false, err
	}
	return js[0], true, nil
}

func (s *SQLite) RecordRun(image string, at time.Time, peakVRAMMB int, runtime time.Duration) error {
	_, err := s.db.Exec(`INSERT INTO image_runs (image, at, peak_vram_mb, runtime_ms) VALUES (?, ?, ?, ?)`,
		image, at.UnixNano(), peakVRAMMB, runtime.Milliseconds())
	return err
}

func (s *SQLite) ImageStats(image string) (ImageStats, bool, error) {
	var runs int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM image_runs WHERE image = ?`, image).Scan(&runs); err != nil || runs == 0 {
		return ImageStats{}, false, err
	}
	rows, err := s.db.Query(`SELECT at, peak_vram_mb, runtime_ms FROM image_runs WHERE image = ? ORDER BY seq DESC LIMIT ?`,
		image, ImageStatsWindow)
	if err != nil {
		return ImageStats{}, false, err
	}
	defer rows.Close()
	st := ImageStats{Image: image, Runs: runs}
	var runtimes []int64
	for rows.Next() {
		var at, ms int64
		var peak int
		if err := rows.Scan(&at, &peak, &ms); err != nil {
			return ImageStats{}, false, err
		}
		if len(runtimes) == 0 {
			st.LastRunAt = time.Unix(0, at).UTC()
		}
		st.PeakVRAMMB = max(st.PeakVRAMMB, peak)
		runtimes = append(runtimes, ms)
	}
	if err := rows.Err(); err != nil {
		return ImageStats{}, false, err
	}
	slices.Sort(runtimes)
	n := len(runtimes)
	st.RuntimeMaxS = float64(runtimes[n-1]) / 1000
	st.RuntimeP50S = float64(runtimes[(n-1)/2]+runtimes[n/2]) / 2000
	if st.PeakVRAMMB > 0 {
		st.SuggestedVRAMMB = int(math.Ceil(float64(st.PeakVRAMMB) * 1.2))
	}
	return st, true, nil
}

func (s *SQLite) AllImageStats() ([]ImageStats, error) {
	rows, err := s.db.Query(`SELECT DISTINCT image FROM image_runs ORDER BY image`)
	if err != nil {
		return nil, err
	}
	var images []string
	for rows.Next() {
		var img string
		if err := rows.Scan(&img); err != nil {
			rows.Close()
			return nil, err
		}
		images = append(images, img)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]ImageStats, 0, len(images))
	for _, img := range images {
		st, ok, err := s.ImageStats(img)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, st)
		}
	}
	return out, nil
}

func (s *SQLite) List(limit int) ([]Job, error) {
	return s.query(`SELECT data FROM jobs ORDER BY created_at DESC LIMIT ?`, limit)
}

func (s *SQLite) Unfinished() ([]Job, error) {
	return s.query(`SELECT data FROM jobs WHERE state IN (?, ?, ?) ORDER BY created_at`,
		string(StatePending), string(StateQueued), string(StateRunning))
}

func (s *SQLite) query(q string, args ...any) ([]Job, error) {
	rows, err := s.db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Job
	for rows.Next() {
		var data string
		if err := rows.Scan(&data); err != nil {
			return nil, err
		}
		var j Job
		if err := json.Unmarshal([]byte(data), &j); err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

func (s *SQLite) Update(j Job) error {
	data, err := json.Marshal(j)
	if err != nil {
		return err
	}
	res, err := s.db.Exec(`UPDATE jobs SET state = ?, data = ? WHERE id = ?`, string(j.State), string(data), j.ID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("job %s not found", j.ID)
	}
	return nil
}

func (s *SQLite) AppendEvent(e Event) (Event, error) {
	res, err := s.db.Exec(`INSERT INTO job_events (job_id, at, state, message, reason_code) VALUES (?, ?, ?, ?, ?)`,
		e.JobID, e.At.UnixNano(), string(e.State), e.Message, string(e.ReasonCode))
	if err != nil {
		return Event{}, err
	}
	e.Seq, err = res.LastInsertId()
	return e, err
}

func (s *SQLite) Events(jobID string, after int64) ([]Event, error) {
	rows, err := s.db.Query(`SELECT seq, at, state, message, reason_code FROM job_events WHERE job_id = ? AND seq > ? ORDER BY seq`, jobID, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		e := Event{JobID: jobID}
		var at int64
		var state, code string
		if err := rows.Scan(&e.Seq, &at, &state, &e.Message, &code); err != nil {
			return nil, err
		}
		e.At = time.Unix(0, at).UTC()
		e.State = State(state)
		e.ReasonCode = ReasonCode(code)
		out = append(out, e)
	}
	return out, rows.Err()
}
