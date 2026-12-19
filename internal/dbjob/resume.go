package dbjob

import "context"

// TrackBuild binds a validated physical schema plan to its source identity.
// Retries must use exactly the same bytes and operation digest. A sealed job
// records its token too: every build that can leave private state behind is
// named in the job directory, so its job keeps the table's queue position
// until that state is consumed or settled.
func TrackBuild(ctx context.Context, token, plan string) error {
	j, _ := ctx.Value(key{}).(*Job)
	if j == nil || j.registry.Store == nil {
		return ctx.Err()
	}
	return update(ctx, j.registry.Store, func(d *directory) (bool, error) {
		i := d.index(j.ID)
		if i < 0 {
			return false, ErrJobLost
		}
		a := &d.Active[i]
		if a.Attempt != j.attempt || a.Coordinator != j.registry.Coordinator {
			return false, ErrJobLost
		}
		if a.State != "running" && a.State != "committing" {
			return false, context.Canceled
		}
		if a.Checkpoint != "" {
			if a.Checkpoint != token || a.Plan != plan {
				return false, ErrJobLost
			}
			return false, nil
		}
		a.Checkpoint, a.Plan = token, plan
		return true, nil
	})
}

// Consumed releases the job's token once the change it names took effect:
// activation consumed the private state, so nothing is left to settle and a
// later build of the same job may record its own token.
func Consumed(ctx context.Context, token string) error {
	j, _ := ctx.Value(key{}).(*Job)
	if j == nil || j.registry.Store == nil {
		return nil
	}
	return update(ctx, j.registry.Store, func(d *directory) (bool, error) {
		i := d.index(j.ID)
		if i < 0 {
			return false, ErrJobLost
		}
		a := &d.Active[i]
		if a.Attempt != j.attempt || a.Coordinator != j.registry.Coordinator || reclaiming(a.State) || cleaning(a.State) {
			return false, ErrJobLost
		}
		if a.Checkpoint != token {
			return false, nil
		}
		a.Checkpoint, a.Plan = "", ""
		return true, nil
	})
}

// BeforeDiscard prevents the previous owner from destroying a resumed
// build. Clearing the plan and claiming resumption compete on the same CAS.
func BeforeDiscard(ctx context.Context) error {
	j, _ := ctx.Value(key{}).(*Job)
	if j == nil || j.registry.Store == nil {
		return ctx.Err()
	}
	return update(ctx, j.registry.Store, func(d *directory) (bool, error) {
		i := d.index(j.ID)
		if i < 0 {
			return false, ErrJobLost
		}
		a := &d.Active[i]
		if a.Attempt != j.attempt || a.Coordinator != j.registry.Coordinator || (a.State != "running" && a.State != "cancelling") {
			return false, ErrJobLost
		}
		a.Plan = ""
		return true, nil
	})
}

// Resumable reports whether the job can restart before publication.
func (a Record) Resumable() bool {
	return a.Kind == Schema && a.Plan != "" && a.Checkpoint != "" && (a.State == "running" || a.State == "resume_pending")
}

// ResumeBuild claims the original job, preserving its queue position. Never
// replay after sealing, or if a cancellation or renewal won the race.
func (r *Registry) ResumeBuild(ctx context.Context, a Record, run func(context.Context, Record) error) error {
	if !a.Resumable() || run == nil {
		return ErrJobLost
	}
	var attempt uint64
	err := update(ctx, r.Store, func(d *directory) (bool, error) {
		attempt = 0
		i := d.index(a.ID)
		if i < 0 || d.Active[i] != a {
			return false, nil
		}
		attempt = d.Revision + 1
		rec := &d.Active[i]
		rec.State = "running"
		rec.Attempt, rec.Pulse, rec.Coordinator = attempt, attempt, r.Coordinator
		return true, nil
	})
	if err != nil || attempt == 0 {
		return err
	}
	jc := &jobContext{Context: ctx, job: Job{entry: entry{Info: a.Info, owner: a.Owner}, registry: r, attempt: attempt}}
	jc.job.State = "running"
	err = run(jc, a)
	if err == nil && jc.job.State != "committing" {
		err = ErrJobLost
	}
	return jc.job.Complete(jc, err)
}
