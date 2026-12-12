package poweractions

import "sort"

// sortJobsByAge orders terminal jobs oldest-first using creation time, with
// the record ID as a deterministic tiebreaker.
func sortJobsByAge(jobs []*job) {
	sort.Slice(jobs, func(i, j int) bool {
		if !jobs[i].rec.CreatedAt.Equal(jobs[j].rec.CreatedAt) {
			return jobs[i].rec.CreatedAt.Before(jobs[j].rec.CreatedAt)
		}
		return jobs[i].rec.ID < jobs[j].rec.ID
	})
}
