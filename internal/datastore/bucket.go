// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/podplane/adapters/storage"
	"github.com/podplane/adapters/storage/awss3"
	"github.com/podplane/adapters/storage/googlecloudstorage"

	"github.com/netsy-dev/netsy/v2/internal/config"
)

// OpenBucket opens the Cluster's bucket under its configured key prefix.
func OpenBucket(ctx context.Context, c config.StorageConfig) (storage.Bucket, func(), error) {
	var bucket storage.Bucket
	cleanup := func() {}
	sse, kms := "AES256", ""
	if c.Encryption == "customer-managed" {
		sse, kms = "aws:kms", c.KMSKeyID
	}
	switch c.Provider {
	case "s3":
		awsCfg, err := awsconfig.LoadDefaultConfig(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("load AWS config: %w", err)
		}
		if role := os.Getenv("AWS_ROLE_ARN"); role != "" {
			provider := stscreds.NewAssumeRoleProvider(sts.NewFromConfig(awsCfg), role, func(o *stscreds.AssumeRoleOptions) {
				o.RoleSessionName = os.Getenv("AWS_ROLE_SESSION_NAME")
				if o.RoleSessionName == "" {
					o.RoleSessionName = "netsy-session"
				}
			})
			awsCfg.Credentials = aws.NewCredentialsCache(provider)
		}
		client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
			o.UsePathStyle = os.Getenv("AWS_S3_USE_PATH_STYLE") == "true"
			o.DisableLogOutputChecksumValidationSkipped = o.UsePathStyle
		})
		bucket = awss3.NewFromClient(client, awss3.Config{
			Bucket: c.BucketName, StorageClass: c.Class, ServerSideEncryption: sse, KMSKeyID: kms,
		})
	case "gcs":
		b, err := googlecloudstorage.New(ctx, googlecloudstorage.Config{
			Bucket: c.BucketName, StorageClass: c.Class, KMSKeyName: kms,
		})
		if err != nil {
			return nil, nil, err
		}
		bucket = b
		cleanup = func() { _ = b.Close() }
	default:
		return nil, nil, fmt.Errorf("unsupported storage provider: %q", c.Provider)
	}

	prefix := c.KeyPrefix
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	return storage.WithPrefix(bucket, prefix), cleanup, nil
}
