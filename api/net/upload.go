package net

import (
	"context"
	"errors"

	"github.com/alfg/openencoder/api/types"
)

// Upload uploads a job based on the driver setting.
//
// report receives stage-relative transfer progress in [0,100]; the caller maps
// it onto the job-wide monotonic scale and fences the write by generation.
func Upload(ctx context.Context, job types.Job, report ProgressFunc) error {
	db := newData()
	driver, err := db.Settings.GetSetting(types.StorageDriver)
	if err != nil || driver == nil {
		return errors.New("no driver set")
	}

	if driver.Value == "s3" {
		return s3Upload(ctx, job, report)
	} else if driver.Value == "ftp" {
		return ftpUpload(job)
	}
	return errors.New("no driver set")
}

// GetUploader gets the upload function.
func s3Upload(ctx context.Context, job types.Job, report ProgressFunc) error {
	// Get credentials from settings.
	db := newData()
	settings := db.Settings.GetSettings()

	config := S3Config{
		AccessKey:      types.GetSetting(types.S3AccessKey, settings),
		SecretKey:      types.GetSetting(types.S3SecretKey, settings),
		Provider:       types.GetSetting(types.S3Provider, settings),
		Region:         types.GetSetting(types.S3OutboundBucketRegion, settings),
		InboundBucket:  types.GetSetting(types.S3InboundBucket, settings),
		OutboundBucket: types.GetSetting(types.S3OutboundBucket, settings),
	}

	s3 := NewS3(config)
	return s3.Upload(ctx, job, report)
}

// GetFTPUploader sets the FTP upload function.
func ftpUpload(job types.Job) error {
	db := newData()
	settings := db.Settings.GetSettings()

	addr := types.GetSetting(types.FTPAddr, settings)
	user := types.GetSetting(types.FTPUsername, settings)
	pass := types.GetSetting(types.FTPPassword, settings)

	f := NewFTP(addr, user, pass)
	return f.Upload(job)
}
