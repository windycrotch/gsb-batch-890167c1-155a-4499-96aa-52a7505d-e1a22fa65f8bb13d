package net

import (
	"context"
	"errors"

	"github.com/alfg/openencoder/api/types"
)

// Download downloads a job source based on the driver setting.
//
// report receives stage-relative transfer progress in [0,100]; the caller maps
// it onto the job-wide monotonic scale and fences the write by generation.
func Download(ctx context.Context, job types.Job, report ProgressFunc) error {
	db := newData()
	setting, err := db.Settings.GetSetting(types.StorageDriver)
	if err != nil || setting == nil {
		return errors.New("no driver set")
	}
	driver := setting.Value

	if driver == "s3" {
		return s3Download(ctx, job, report)
	} else if driver == "ftp" {
		return ftpDownload(ctx, job)
	}
	return errors.New("no driver set")
}

// GetPresignedURL gets a presigned URL from S3.
func GetPresignedURL(job types.Job) (string, error) {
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
	return s3.GetPresignedURL(job)
}

// S3Download sets the download function.
func s3Download(ctx context.Context, job types.Job, report ProgressFunc) error {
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
	return s3.Download(ctx, job, report)
}

// FTPDownload sets the FTP download function.
func ftpDownload(_ context.Context, job types.Job) error {
	db := newData()
	settings := db.Settings.GetSettings()

	addr := types.GetSetting(types.FTPAddr, settings)
	user := types.GetSetting(types.FTPUsername, settings)
	pass := types.GetSetting(types.FTPPassword, settings)

	f := NewFTP(addr, user, pass)
	return f.Download(job)
}
