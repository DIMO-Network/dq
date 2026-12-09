package graph

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/DIMO-Network/dauth/pkg/tokenclaims"
	"github.com/DIMO-Network/dq/internal/graph/model"
	"github.com/DIMO-Network/dq/pkg/grpc"
	"github.com/DIMO-Network/server-garage/pkg/gql/errorhandler"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	errNoTokenClaims     = "unauthorized: no token claims"
	errNoPermission      = "unauthorized: token does not hold raw:read for this subject, or documents:read for a filter naming only dimo.document.* types"
	errNoAccessToSubject = "unauthorized: token does not have access to this subject"
)

// documentTypePrefix is the type namespace of documents about a vehicle, such
// as dimo.document.thing.definition (a v2 car's details) or
// dimo.document.vehicle.registration: what documents:read reads.
const documentTypePrefix = "dimo.document."

// requireSubjectOptsByDID checks that the token may read the requested
// subject's cloud events and builds the search options, with the time bounds
// clamped to the ability's windows: an unbounded filter becomes bounded by
// the coverage, a bounded one is narrowed, and a filter that straddles a gap
// in coverage is refused so the caller splits it.
//
// raw:read reads every event. documents:read reads documents only, so it
// serves a filter whose types are all dimo.document.*: the controller of a
// car reading its details, or an app under a grant holding documents:read.
func (r *queryResolver) requireSubjectOptsByDID(ctx context.Context, requestedDID string, filter *model.CloudEventFilter) (*grpc.AdvancedSearchOptions, error) {
	tok, _ := ctx.Value(ClaimsContextKey{}).(*tokenclaims.Token)
	if tok == nil {
		return nil, errorhandler.NewUnauthorizedError(ctx, errors.New(errNoTokenClaims))
	}
	if !tok.Covers(requestedDID) {
		return nil, errorhandler.NewUnauthorizedError(ctx, errors.New(errNoAccessToSubject))
	}
	opts := filterToAdvancedSearchOptions(filter, requestedDID)
	ws, ok := tok.Holds(requestedDID, tokenclaims.AbilityRawRead)
	if !ok && onlyDocuments(opts) {
		ws, ok = tok.Holds(requestedDID, tokenclaims.AbilityDocumentsRead)
	}
	if !ok {
		return nil, errorhandler.NewUnauthorizedError(ctx, errors.New(errNoPermission))
	}
	if ws == nil {
		return opts, nil
	}
	after, before, err := clampSearch(ws, opts.After, opts.Before)
	if err != nil {
		return nil, errorhandler.NewUnauthorizedError(ctx, err)
	}
	opts.After, opts.Before = after, before
	return opts, nil
}

// onlyDocuments reports whether the search is limited to document types:
// at least one type, every one of them dimo.document.<something>.
func onlyDocuments(opts *grpc.AdvancedSearchOptions) bool {
	types := opts.GetType().GetIn()
	if len(types) == 0 {
		return false
	}
	for _, t := range types {
		if !strings.HasPrefix(t, documentTypePrefix) || len(t) == len(documentTypePrefix) {
			return false
		}
	}
	return true
}

// clampSearch narrows an optional [after, before) to the windows.
func clampSearch(ws tokenclaims.Windows, after, before *timestamppb.Timestamp) (*timestamppb.Timestamp, *timestamppb.Timestamp, error) {
	var from, to *time.Time
	if after != nil {
		t := after.AsTime()
		from = &t
	}
	if before != nil {
		t := before.AsTime()
		to = &t
	}
	pieces := ws.ClampOpen(from, to)
	switch len(pieces) {
	case 0:
		return nil, nil, fmt.Errorf("unauthorized: token covers nothing in the requested range")
	case 1:
		var outAfter, outBefore *timestamppb.Timestamp
		if pieces[0].Start != nil {
			outAfter = timestamppb.New(*pieces[0].Start)
		}
		if pieces[0].End != nil {
			outBefore = timestamppb.New(*pieces[0].End)
		}
		return outAfter, outBefore, nil
	default:
		return nil, nil, fmt.Errorf("unauthorized: requested range straddles a gap in coverage; query the covered ranges separately")
	}
}
