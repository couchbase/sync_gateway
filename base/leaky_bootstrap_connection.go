/*
Copyright 2026-Present Couchbase, Inc.
Use of this software is governed by the Business Source License included in
the file licenses/BSL-Couchbase.txt.  As of the Change Date specified in that
file, in accordance with the Business Source License, use of this software will
be governed by the Apache License, Version 2.0, included in the file
licenses/APL2.txt.
*/

package base

import "context"

var _ BootstrapConnection = &LeakyBootstrapConnection{}

// LeakyBootstrapConnection is a wrapper around a BootstrapConnection to support forced errors. For testing use only.
type LeakyBootstrapConnection struct {
	BootstrapConnection
	config LeakyBootstrapConnectionConfig
}

// LeakyBootstrapConnectionConfig configures the hooks of a LeakyBootstrapConnection.
type LeakyBootstrapConnectionConfig struct {
	// BeforeDeleteMetadataDocument runs before DeleteMetadataDocument, to simulate a concurrent writer.
	BeforeDeleteMetadataDocument func(bucket, key string)
	// AfterDeleteMetadataDocument runs after DeleteMetadataDocument, to simulate a concurrent writer.
	AfterDeleteMetadataDocument func(bucket, key string)
	// BeforeGetMetadataDocument runs before GetMetadataDocument. A non-nil error is returned in place of the read.
	BeforeGetMetadataDocument func(bucket, key string) error
	// AfterGetConfigBuckets runs after GetConfigBuckets, and its result replaces the bucket list.
	AfterGetConfigBuckets func(buckets []string) []string
	// BeforeWriteMetadataDocument runs before WriteMetadataDocument, to simulate a concurrent writer.
	BeforeWriteMetadataDocument func(bucket, key string)
}

// NewLeakyBootstrapConnection creates a wrapper around a BootstrapConnection to support forced errors.
func NewLeakyBootstrapConnection(conn BootstrapConnection, config LeakyBootstrapConnectionConfig) *LeakyBootstrapConnection {
	return &LeakyBootstrapConnection{
		BootstrapConnection: conn,
		config:              config,
	}
}

// WithKVOpStat wraps the counting connection too, so that its forced errors still apply.
func (c *LeakyBootstrapConnection) WithKVOpStat(stat *SgwIntStat) BootstrapConnection {
	return NewLeakyBootstrapConnection(c.BootstrapConnection.WithKVOpStat(stat), c.config)
}

func (c *LeakyBootstrapConnection) DeleteMetadataDocument(ctx context.Context, bucket, key string, cas uint64) error {
	if c.config.BeforeDeleteMetadataDocument != nil {
		c.config.BeforeDeleteMetadataDocument(bucket, key)
	}
	err := c.BootstrapConnection.DeleteMetadataDocument(ctx, bucket, key, cas)
	if c.config.AfterDeleteMetadataDocument != nil {
		c.config.AfterDeleteMetadataDocument(bucket, key)
	}
	return err
}

func (c *LeakyBootstrapConnection) GetMetadataDocument(ctx context.Context, bucket, key string, valuePtr any) (uint64, error) {
	if c.config.BeforeGetMetadataDocument != nil {
		if err := c.config.BeforeGetMetadataDocument(bucket, key); err != nil {
			return 0, err
		}
	}
	return c.BootstrapConnection.GetMetadataDocument(ctx, bucket, key, valuePtr)
}

func (c *LeakyBootstrapConnection) GetConfigBuckets(ctx context.Context) ([]string, error) {
	buckets, err := c.BootstrapConnection.GetConfigBuckets(ctx)
	if err != nil || c.config.AfterGetConfigBuckets == nil {
		return buckets, err
	}
	return c.config.AfterGetConfigBuckets(buckets), nil
}

// WriteMetadataDocument runs the BeforeWriteMetadataDocument callback, if there is one, and then writes the document.
func (c *LeakyBootstrapConnection) WriteMetadataDocument(ctx context.Context, bucket, key string, cas uint64, valuePtr any) (uint64, error) {
	if c.config.BeforeWriteMetadataDocument != nil {
		c.config.BeforeWriteMetadataDocument(bucket, key)
	}
	return c.BootstrapConnection.WriteMetadataDocument(ctx, bucket, key, cas, valuePtr)
}
