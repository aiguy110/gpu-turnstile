package rental

import (
	"database/sql"
	"errors"
	"time"

	_ "modernc.org/sqlite"
)

// Plan is the durable record of a machine that is to be, or is, rented for a
// job.
type Plan struct {
	Job, Node string
	// Instance is the provider's ID of the machine; empty until the provider
	// answers.
	Instance     string
	PricePerHour float64
	PlannedAt    time.Time
	Deadline     time.Time // when the machine destroys itself
	// Released: the machine is to be destroyed, and the plan with it.
	Released bool
	Reason   string // why it was released
	Failed   string // why destroying it failed
	Message  string // what the provider last said about it
}

const schema = `
CREATE TABLE IF NOT EXISTS plans (
  job      TEXT PRIMARY KEY,
  node     TEXT NOT NULL,
  instance TEXT NOT NULL,
  price    REAL NOT NULL,
  planned  INTEGER NOT NULL,
  deadline INTEGER NOT NULL,
  released INTEGER NOT NULL,
  reason   TEXT NOT NULL,
  failed   TEXT NOT NULL,
  message  TEXT NOT NULL
);
-- What each rental counts against the limits: the most it can cost while the
-- machine may exist (gone = 0), then an estimate, then the bill (settled).
CREATE TABLE IF NOT EXISTS costs (
  job      TEXT NOT NULL,
  planned  INTEGER NOT NULL,
  instance TEXT NOT NULL,
  usd      REAL NOT NULL,
  gone     INTEGER NOT NULL,
  settled  INTEGER NOT NULL,
  PRIMARY KEY (job, planned)
);`

const columns = `job,node,instance,price,planned,deadline,released,reason,failed,message`

// Store keeps the plans.
type Store struct{ db *sql.DB }

// OpenStore opens or creates the plan database.
func OpenStore(path string) (*Store, error) {
	// synchronous=FULL: a plan must outlive a crash right after it is written.
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

const putPlan = `INSERT OR REPLACE INTO plans (` + columns + `) VALUES (?,?,?,?,?,?,?,?,?,?)`

func (p Plan) values() []any {
	return []any{p.Job, p.Node, p.Instance, p.PricePerHour, p.PlannedAt.UnixMilli(), p.Deadline.UnixMilli(), p.Released, p.Reason, p.Failed, p.Message}
}

// Put writes the plan of its job.
func (s *Store) Put(p Plan) error {
	_, err := s.db.Exec(putPlan, p.values()...)
	return err
}

func (s *Store) tx(f func(*sql.Tx) error) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := f(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// Reserve writes a new plan together with the most its machine can cost.
func (s *Store) Reserve(p Plan, usd float64) error {
	return s.tx(func(tx *sql.Tx) error {
		if _, err := tx.Exec(putPlan, p.values()...); err != nil {
			return err
		}
		_, err := tx.Exec(`INSERT INTO costs (job,planned,instance,usd,gone,settled) VALUES (?,?,'',?,0,0)`,
			p.Job, p.PlannedAt.UnixMilli(), usd)
		return err
	})
}

// Reserved is what the plan's rental counts against the limits.
func (s *Store) Reserved(p Plan) (usd float64, err error) {
	err = s.db.QueryRow(`SELECT usd FROM costs WHERE job = ? AND planned = ?`, p.Job, p.PlannedAt.UnixMilli()).Scan(&usd)
	return usd, err
}

// End deletes a plan whose machine is gone, or never was, and records what the
// rental counts from now on. One without an instance counts nothing, and there
// is no bill to wait for.
func (s *Store) End(p Plan, usd float64, now time.Time) error {
	return s.tx(func(tx *sql.Tx) error {
		var err error
		if p.Instance == "" {
			_, err = tx.Exec(`DELETE FROM costs WHERE job = ? AND planned = ?`, p.Job, p.PlannedAt.UnixMilli())
		} else {
			_, err = tx.Exec(`UPDATE costs SET instance = ?, usd = ?, gone = ? WHERE job = ? AND planned = ?`,
				p.Instance, usd, now.UnixMilli(), p.Job, p.PlannedAt.UnixMilli())
		}
		if err != nil {
			return err
		}
		_, err = tx.Exec(`DELETE FROM plans WHERE job = ?`, p.Job)
		return err
	})
}

// Spent is what the rentals of the job, and all rentals, count against the
// limits.
func (s *Store) Spent(job string) (ofJob, total float64, err error) {
	err = s.db.QueryRow(`SELECT COALESCE(SUM(CASE WHEN job = ? THEN usd END), 0), COALESCE(SUM(usd), 0) FROM costs`, job).Scan(&ofJob, &total)
	return ofJob, total, err
}

// Cost is a rental whose machine is gone and whose bill is awaited.
type Cost struct {
	Job, Instance     string
	USD               float64
	PlannedAt, GoneAt time.Time
}

// Unsettled returns the rentals without a bill whose machine has been gone
// since before, in the order they were planned.
func (s *Store) Unsettled(before time.Time) (costs []Cost, err error) {
	rows, err := s.db.Query(`SELECT job,instance,usd,planned,gone FROM costs WHERE settled = 0 AND gone > 0 AND gone <= ? ORDER BY planned`, before.UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var c Cost
		var planned, gone int64
		if err := rows.Scan(&c.Job, &c.Instance, &c.USD, &planned, &gone); err != nil {
			return nil, err
		}
		c.PlannedAt, c.GoneAt = time.UnixMilli(planned), time.UnixMilli(gone)
		costs = append(costs, c)
	}
	return costs, rows.Err()
}

// Settle records what a rental cost in the end.
func (s *Store) Settle(c Cost, usd float64) error {
	_, err := s.db.Exec(`UPDATE costs SET usd = ?, settled = 1 WHERE job = ? AND planned = ?`, usd, c.Job, c.PlannedAt.UnixMilli())
	return err
}

func scan(row interface{ Scan(...any) error }) (p Plan, err error) {
	var planned, deadline int64
	err = row.Scan(&p.Job, &p.Node, &p.Instance, &p.PricePerHour, &planned, &deadline, &p.Released, &p.Reason, &p.Failed, &p.Message)
	p.PlannedAt, p.Deadline = time.UnixMilli(planned), time.UnixMilli(deadline)
	return p, err
}

// Get returns the plan of a job.
func (s *Store) Get(job string) (p Plan, ok bool, err error) {
	p, err = scan(s.db.QueryRow(`SELECT `+columns+` FROM plans WHERE job = ?`, job))
	if errors.Is(err, sql.ErrNoRows) {
		return Plan{}, false, nil
	}
	return p, err == nil, err
}

// All returns every plan.
func (s *Store) All() (plans []Plan, err error) {
	rows, err := s.db.Query(`SELECT ` + columns + ` FROM plans ORDER BY planned`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		p, err := scan(rows)
		if err != nil {
			return nil, err
		}
		plans = append(plans, p)
	}
	return plans, rows.Err()
}
