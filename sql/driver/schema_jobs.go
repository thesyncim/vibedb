package driver

import (
	"context"

	"github.com/thesyncim/vibedb/internal/schemajob"
)

type JobInfo = schemajob.Info

func (c *conn) jobRegistry() *schemajob.Registry {
	if c.db != nil {
		return &c.db.jobs
	}
	return &c.memory.jobs
}

func (s *Session) Jobs(ctx context.Context) ([]JobInfo, error) {
	if err := s.live(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.conn.jobRegistry().List(s.conn.jobOwner), nil
}
func (s *Session) CancelJob(ctx context.Context, id uint64) (bool, error) {
	if err := s.live(); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return s.conn.jobRegistry().Cancel(s.conn.jobOwner, id), nil
}

// BindJobOwner scopes job visibility to the authenticated wire principal.
// Call once during session initialization, before handing it to the client.
func (s *Session) BindJobOwner(user string) { s.conn.jobOwner = user }
