/*
Copyright 2020-Present Couchbase, Inc.

Use of this software is governed by the Business Source License included in
the file licenses/BSL-Couchbase.txt.  As of the Change Date specified in that
file, in accordance with the Business Source License, use of this software will
be governed by the Apache License, Version 2.0, included in the file
licenses/APL2.txt.
*/

package db

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	"github.com/couchbase/go-blip"
	"github.com/couchbase/sync_gateway/base"
)

var (
	// compressedTypes are MIME types that explicitly indicate they're compressed:
	compressedTypes = regexp.MustCompile(`(?i)\bg?zip\b`)

	// goodTypes are MIME types that are compressible:
	goodTypes = regexp.MustCompile(`(?i)(^text)|(xml\b)|(\b(html|json|yaml)\b)`)

	// badTypes are MIME types that are generally incompressible:
	badTypes = regexp.MustCompile(`(?i)^(audio|image|video)/`)
	// An interesting type is SVG (image/svg+xml) which matches _both_! (It's compressible.)
	// See <http://www.iana.org/assignments/media-types/media-types.xhtml>

	// badFilenames are filename extensions of incompressible types:
	badFilenames = regexp.MustCompile(`(?i)\.(zip|t?gz|rar|7z|jpe?g|png|gif|svgz|mp3|m4a|ogg|wav|aiff|mp4|mov|avi|theora)$`)
)

// maxBlipMessageSize is the maximum size of an incoming BLIP message after decompression. It leaves plenty of room above
// the 20MB document and attachment limits of Couchbase Server.
const maxBlipMessageSize = 64 * 1024 * 1024

// NewSGBlipContext returns a go-blip context with the given ID, initialized for use in Sync Gateway. Returns a new context updating the correlation ID.
func NewSGBlipContext(ctx context.Context, id string, origin []string, cancelCtx context.Context) (context.Context, *blip.Context, error) {
	return NewSGBlipContextWithProtocols(ctx, id, origin, supportedSubprotocols(), cancelCtx)
}

// NewSGBlipContextWithProtocols returns a go-blip context with the given ID, initialized for use in Sync Gateway allowing specification of custom protocols. Returns a new context updating the correlation ID.
func NewSGBlipContextWithProtocols(ctx context.Context, id string, origin []string, protocols []string, cancelCtx context.Context) (context.Context, *blip.Context, error) {
	opts := blip.ContextOptions{
		Origin:         origin,
		ProtocolIds:    protocols,
		CancelCtx:      cancelCtx,
		MaxMessageSize: maxBlipMessageSize,
	}
	// for backwards compatibility, the correlation ID is formatted slightly differently:
	// - /ks/_blipsync uses a correlation id like c:[1234] since id == ""
	// - active replicator code uses a correlation id like but the active replicator uses an id like c:replname-pull
	var bc *blip.Context
	var err error
	if id == "" {
		bc, err = blip.NewContext(opts)
		ctx = base.CorrelationIDLogCtx(ctx, base.FormatBlipContextID(bc.ID))
	} else {
		bc, err = blip.NewContextCustomID(id, opts)
		ctx = base.CorrelationIDLogCtx(ctx, bc.ID)
	}
	if err != nil {
		return nil, nil, err
	}
	bc.LogMessages = base.LogTraceEnabled(ctx, base.KeyWebSocket)
	bc.LogFrames = base.LogTraceEnabled(ctx, base.KeyWebSocketFrame)
	bc.Logger = defaultBlipLogger(ctx)

	return ctx, bc, nil
}

// defaultBlipLogger returns a function that can be set as the blip.Context.Logger for Sync Gateway integrated go-blip logging.
func defaultBlipLogger(ctx context.Context) blip.LogFn {
	return func(eventType blip.LogEventType, format string, params ...any) {
		switch eventType {
		case blip.LogFrame:
			base.TracefCtx(ctx, base.KeyWebSocketFrame, format, params...)
		case blip.LogMessage:
			base.TracefCtx(ctx, base.KeyWebSocket, format, params...)
		default:
			base.InfofCtx(ctx, base.KeyWebSocket, format, params...)
		}
	}
}

// blipRevMessageProperties returns a set of BLIP message properties for the given parameters.
func blipRevMessageProperties(revisionHistory []string, deleted bool, seq SequenceID, replacedRevID string, revTreeProperty []string) (blip.Properties, error) {
	properties := make(blip.Properties)

	seqJSON, err := base.JSONMarshal(seq)
	if err != nil {
		return nil, fmt.Errorf("could not marshal sequence %v: %v", seq, err)
	}
	properties[RevMessageSequence] = string(seqJSON)

	if len(revisionHistory) > 0 {
		properties[RevMessageHistory] = strings.Join(revisionHistory, ",")
	}

	if len(revTreeProperty) > 0 {
		properties[RevMessageTreeHistory] = strings.Join(revTreeProperty, ",")
	}

	if deleted {
		properties[RevMessageDeleted] = "1"
	}

	if replacedRevID != "" {
		properties[RevMessageReplacedRev] = replacedRevID
	}

	return properties, nil
}

// Returns true if this attachment is worth trying to compress.
func isCompressible(filename string, meta map[string]any) bool {
	if meta["encoding"] != nil {
		return false
	} else if badFilenames.MatchString(filename) {
		return false
	} else if mimeType, ok := meta["content_type"].(string); ok && mimeType != "" {
		return !compressedTypes.MatchString(mimeType) &&
			(goodTypes.MatchString(mimeType) ||
				!badTypes.MatchString(mimeType))
	}
	return true // be optimistic by default
}
