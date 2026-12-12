package server

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/alfg/openencoder/api/data"
	"github.com/alfg/openencoder/api/types"
	"github.com/gin-gonic/gin"
)

type request struct {
	Preset      string `json:"preset" binding:"required"`
	Source      string `json:"source" binding:"required"`
	Destination string `json:"dest" binding:"required"`
}

type updateRequest struct {
	Status string `json:"status"`
}

type response struct {
	Message string     `json:"message"`
	Status  int        `json:"status"`
	Job     *types.Job `json:"job"`
}

// requireJobOperator enforces admin/operator role. It returns false after
// writing the 401 response when the caller is not authorized.
func requireJobOperator(c *gin.Context) bool {
	user, _ := c.Get(JwtIdentityKey)
	if !isAdminOrOperator(user) {
		c.JSON(http.StatusUnauthorized, gin.H{"message": "unauthorized"})
		return false
	}
	return true
}

// parseJobID parses the :id path parameter, writing a 400 on failure.
func parseJobID(c *gin.Context) (int64, bool) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || id <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{
			"status":  http.StatusBadRequest,
			"message": "invalid job id",
		})
		return 0, false
	}
	return id, true
}

func createJobHandler(c *gin.Context) {
	if !requireJobOperator(c) {
		return
	}

	// Decode json.
	var json request
	if err := c.ShouldBindJSON(&json); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	svc := currentJobService()
	created, err := svc.Create(CreateJobRequest{
		Preset:      json.Preset,
		Source:      json.Source,
		Destination: json.Destination,
	})
	if err != nil {
		if errors.Is(err, ErrQueueUnavailable) {
			c.JSON(http.StatusBadGateway, gin.H{
				"status":  http.StatusBadGateway,
				"message": "job persisted but queue is unavailable",
			})
			return
		}
		log.Error("failed to create job: ", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"status":  http.StatusInternalServerError,
			"message": "error creating job",
		})
		return
	}

	c.JSON(http.StatusCreated, response{
		Message: "Job created",
		Status:  http.StatusCreated,
		Job:     created,
	})
}

func getJobsHandler(c *gin.Context) {
	page := c.DefaultQuery("page", "1")
	count := c.DefaultQuery("count", "10")
	pageInt, _ := strconv.Atoi(page)
	countInt, _ := strconv.Atoi(count)

	if pageInt < 1 {
		pageInt = 1
	}
	// Bound page sizes so a crafted count cannot force an oversized scan.
	if countInt < 1 {
		countInt = 10
	}
	if countInt > 100 {
		countInt = 100
	}

	svc := currentJobService()
	jobs, err := svc.Store.ListJobs((pageInt-1)*countInt, countInt)
	if err != nil {
		log.Error("failed to list jobs: ", err)
		c.JSON(http.StatusInternalServerError, gin.H{"message": "error fetching jobs"})
		return
	}
	jobsCount, err := svc.Store.CountJobs()
	if err != nil {
		log.Error("failed to count jobs: ", err)
		c.JSON(http.StatusInternalServerError, gin.H{"message": "error fetching jobs"})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"count": jobsCount,
		"items": jobs,
	})
}

func getJobsByIDHandler(c *gin.Context) {
	id, ok := parseJobID(c)
	if !ok {
		return
	}

	job, err := currentJobService().Store.GetJobByID(id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{
			"status":  http.StatusNotFound,
			"message": "Job does not exist",
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status": http.StatusOK,
		"job":    job,
	})
}

func updateJobByIDHandler(c *gin.Context) {
	id, ok := parseJobID(c)
	if !ok {
		return
	}
	if !requireJobOperator(c) {
		return
	}

	// Decode json.
	var json updateRequest
	if err := c.ShouldBindJSON(&json); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	svc := currentJobService()
	job, err := svc.Store.GetJobByID(id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{
			"status":  http.StatusNotFound,
			"message": "Job does not exist",
		})
		return
	}

	// The lifecycle endpoints own the state machine. The legacy PUT handler
	// only applies an explicit administrative status when one is supplied and
	// always records the before/after transition in the log.
	if json.Status != "" && json.Status != job.Status {
		if err := svc.Store.AdminSetJobStatus(id, json.Status); err != nil {
			log.Error("failed to update job status: ", err)
			c.JSON(http.StatusInternalServerError, gin.H{
				"status":  http.StatusInternalServerError,
				"message": "error updating job",
			})
			return
		}
		job, err = svc.Store.GetJobByID(id)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{
				"status":  http.StatusInternalServerError,
				"message": "error reading job",
			})
			return
		}
	}

	c.JSON(http.StatusOK, job)
}

func getJobStatusByIDHandler(c *gin.Context) {
	id, ok := parseJobID(c)
	if !ok {
		return
	}

	job, err := currentJobService().Store.GetJobByID(id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{
			"status":  http.StatusNotFound,
			"message": "Job does not exist",
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status":     http.StatusOK,
		"job_status": job.Status,
		"attempt":    job.Attempt,
		"progress":   job.Progress,
	})
}

// getJobHistoryByIDHandler returns the auditable state-transition trail.
func getJobHistoryByIDHandler(c *gin.Context) {
	id, ok := parseJobID(c)
	if !ok {
		return
	}

	svc := currentJobService()
	if _, err := svc.Store.GetJobByID(id); err != nil {
		c.JSON(http.StatusNotFound, gin.H{
			"status":  http.StatusNotFound,
			"message": "Job does not exist",
		})
		return
	}

	history, err := svc.Store.GetJobHistory(id, 100)
	if err != nil {
		log.Error("failed to fetch job history: ", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"status":  http.StatusInternalServerError,
			"message": "error fetching job history",
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status":  http.StatusOK,
		"history": history,
	})
}

// cancelJobByIDHandler cancels an active job.
//
// The durable transition is atomic and generation-independent at the API
// boundary (it locks the row and moves any active status to cancelled). Once
// this handler returns 200 with changed=true the job is terminal and no worker
// write can move it to uploading or completed. Repeated cancels of an already
// cancelled job return 200 idempotently; cancelling completed/error returns
// 409.
func cancelJobByIDHandler(c *gin.Context) {
	id, ok := parseJobID(c)
	if !ok {
		return
	}
	if !requireJobOperator(c) {
		return
	}

	out, err := currentJobService().Cancel(id)
	status := CancelHTTPStatus(out, err)
	if status != http.StatusOK {
		if errors.Is(err, data.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{
				"status":  http.StatusNotFound,
				"message": "Job does not exist",
			})
			return
		}
		if status == http.StatusConflict {
			c.JSON(http.StatusConflict, gin.H{
				"status":     http.StatusConflict,
				"message":    "job cannot be cancelled from terminal status " + out.Status,
				"job_status": out.Status,
				"previous":   out.FromStatus,
				"idempotent": !out.Changed,
			})
			return
		}
		log.Error("cancel job failed: ", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"status":  http.StatusInternalServerError,
			"message": "error cancelling job",
		})
		return
	}

	// API-level audit line (the data layer records the same transition in the
	// history table and its own lifecycle log).
	log.Infof("job cancel API: guid=%s id=%d attempt=%d from=%s to=%s changed=%v",
		out.GUID, out.ID, out.Attempt, out.FromStatus, out.Status, out.Changed)

	c.JSON(http.StatusOK, gin.H{
		"status":     http.StatusOK,
		"message":    "Job cancelled",
		"job_status": out.Status,
		"guid":       out.GUID,
		"attempt":    out.Attempt,
		"previous":   out.FromStatus,
		"changed":    out.Changed,
		"idempotent": !out.Changed,
	})
}

// restartJobByIDHandler re-queues a cancelled or failed job.
//
// Only cancelled/error jobs are accepted (409 otherwise). The original row and
// GUID are reused and the attempt generation is incremented, so no duplicate
// job record is ever created and stale streams cannot run. Exactly one queue
// message for the new generation is published.
func restartJobByIDHandler(c *gin.Context) {
	id, ok := parseJobID(c)
	if !ok {
		return
	}
	if !requireJobOperator(c) {
		return
	}

	job, fromStatus, err := currentJobService().Restart(id)
	if err != nil {
		status := RestartHTTPStatus(err)
		switch status {
		case http.StatusNotFound:
			c.JSON(http.StatusNotFound, gin.H{
				"status":  http.StatusNotFound,
				"message": "Job does not exist",
			})
		case http.StatusConflict:
			c.JSON(http.StatusConflict, gin.H{
				"status":  http.StatusConflict,
				"message": "job can only be restarted from cancelled or error",
				"current": fromStatus,
			})
		case http.StatusBadGateway:
			c.JSON(http.StatusBadGateway, gin.H{
				"status":  http.StatusBadGateway,
				"message": "job state was reset but the queue is unavailable; retry restart",
			})
		default:
			log.Error("restart job failed: ", err)
			c.JSON(http.StatusInternalServerError, gin.H{
				"status":  http.StatusInternalServerError,
				"message": "error restarting job",
			})
		}
		return
	}

	log.Infof("job restart API: guid=%s id=%d attempt=%d from=%s to=%s requeued",
		job.GUID, job.ID, job.Attempt, fromStatus, job.Status)

	c.JSON(http.StatusOK, gin.H{
		"status":     http.StatusOK,
		"message":    "Job restarted",
		"job_status": job.Status,
		"guid":       job.GUID,
		"attempt":    job.Attempt,
		"previous":   fromStatus,
		"job":        job,
	})
}
