// Copyright 2022 The TVL Contributors
// SPDX-License-Identifier: Apache-2.0

// AWS S3 storage backend for Nixery.
package storage

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	log "github.com/sirupsen/logrus"
)

type S3Backend struct {
	bucket     string
	region     string
	client     *s3.Client
	uploader   *manager.Uploader
	downloader *manager.Downloader
}

// Constructs a new S3 bucket backend based on the configured
// environment variables.
func NewS3Backend() (*S3Backend, error) {
	bucket := os.Getenv("S3_BUCKET")
	if bucket == "" {
		return nil, fmt.Errorf("S3_BUCKET must be configured for S3 usage")
	}

	region := os.Getenv("AWS_REGION")
	if region == "" {
		region = "us-east-1"
	}

	ctx := context.Background()
	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(region))
	if err != nil {
		log.WithError(err).Fatal("failed to set up S3 client")
	}

	client := s3.NewFromConfig(cfg)

	if _, err := client.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(bucket),
	}); err != nil {
		log.WithError(err).WithField("bucket", bucket).Error("could not access configured bucket")
		return nil, err
	}

	uploader := manager.NewUploader(client)
	downloader := manager.NewDownloader(client)

	return &S3Backend{
		bucket:     bucket,
		region:     region,
		client:     client,
		uploader:   uploader,
		downloader: downloader,
	}, nil
}

func (b *S3Backend) Name() string {
	return "AWS S3 (" + b.bucket + ")"
}

func (b *S3Backend) Persist(ctx context.Context, path, contentType string, f Persister) (string, int64, error) {
	pr, pw := io.Pipe()

	var hash string
	var size int64
	var err error

	uploadDone := make(chan error, 1)
	go func() {
		defer close(uploadDone)

		input := &s3.PutObjectInput{
			Bucket: aws.String(b.bucket),
			Key:    aws.String(path),
			Body:   pr,
		}

		if contentType != "" {
			input.ContentType = aws.String(contentType)
		}

		_, uploadErr := b.uploader.Upload(ctx, input)
		uploadDone <- uploadErr
	}()

	hash, size, err = f(pw)
	pw.Close()

	if err != nil {
		pr.CloseWithError(err)
		<-uploadDone
		log.WithError(err).WithField("path", path).Error("failed to write to S3")
		return hash, size, err
	}

	uploadErr := <-uploadDone
	if uploadErr != nil {
		log.WithError(uploadErr).WithField("path", path).Error("failed to complete S3 upload")
		return hash, size, uploadErr
	}

	return hash, size, nil
}

func (b *S3Backend) Fetch(ctx context.Context, path string) (io.ReadCloser, error) {
	// Probe whether the file exists before trying to fetch it
	_, err := b.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(path),
	})
	if err != nil {
		return nil, err
	}

	resp, err := b.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(path),
	})
	if err != nil {
		return nil, err
	}

	return resp.Body, nil
}

func (b *S3Backend) Move(ctx context.Context, old, new string) error {
	_, err := b.client.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket:     aws.String(b.bucket),
		Key:        aws.String(new),
		CopySource: aws.String(b.bucket + "/" + old),
	})
	if err != nil {
		return err
	}

	// It seems that 'CopyObject' copies objects instead of
	// renaming/moving them, hence a deletion call afterwards is
	// required.
	if _, err = b.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(old),
	}); err != nil {
		log.WithError(err).WithFields(log.Fields{
			"new": new,
			"old": old,
		}).Warn("failed to delete renamed object")

		// this error should not break renaming and is not returned
	}

	return nil
}

func (b *S3Backend) Serve(digest string, r *http.Request, w http.ResponseWriter) error {
	url, err := b.constructLayerUrl(digest)
	if err != nil {
		log.WithError(err).WithFields(log.Fields{
			"digest": digest,
			"bucket": b.bucket,
		}).Error("failed to sign S3 URL")

		return err
	}

	log.WithField("digest", digest).Info("redirecting blob request to S3 bucket")

	w.Header().Set("Location", url)
	w.WriteHeader(303)
	return nil
}

// layerRedirect constructs the public URL of the layer object in the S3
// bucket, signs it and redirects the user there.
//
// Signing the URL allows unauthenticated clients to retrieve objects from the
// bucket.
//
// In case signing is not configured, a redirect to s3.amazonaws.com is
// issued, which means the underlying bucket objects need to be publicly
// accessible.
//
// The Docker client is known to follow redirects, but this might not be true
// for all other registry clients.
func (b *S3Backend) constructLayerUrl(digest string) (string, error) {
	log.WithField("layer", digest).Info("redirecting layer request to bucket")
	object := "layers/" + digest

	usePresignedUrls := os.Getenv("S3_USE_PRESIGNED_URLS")
	if usePresignedUrls == "false" {
		if strings.Contains(b.bucket, ".") {
			return ("https://s3." + b.region + ".amazonaws.com/" + b.bucket + "/" + object), nil
		} else {
			return ("https://" + b.bucket + ".s3." + b.region + ".amazonaws.com/" + object), nil
		}
	}

	presignClient := s3.NewPresignClient(b.client)

	opts := s3.PresignOptions{
		Expires: 5 * time.Minute,
	}
	presignedReq, err := presignClient.PresignGetObject(context.TODO(), &s3.GetObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(object),
	}, func(po *s3.PresignOptions) {
		*po = opts
	})

	if err != nil {
		return "", err
	}

	return presignedReq.URL, nil
}
