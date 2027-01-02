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

// Put writes the plan of its job.
func (s *Store) Put(p Plan) error {
	_, err := s.db.Exec(`INSERT OR REPLACE INTO plans (`+columns+`) VALUES (?,?,?,?,?,?,?,?,?,?)`,
		p.Job, p.Node, p.Instance, p.PricePerHour, p.PlannedAt.UnixMilli(), p.Deadline.UnixMilli(), p.Released, p.Reason, p.Failed, p.Message)
	return err
}

func (s *Store) Delete(job string) error {
	_, err := s.db.Exec(`DELETE FROM plans WHERE job = ?`, job)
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
