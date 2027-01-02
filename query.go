package orisun

import (
	"context"
	"errors"
	"io"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	eventstore "github.com/oexza/orisun-client-go/eventstore"
)

// Query reads matching events once, the latest match of each criterion, the rows
// of a view, or, with Follow, every new event until ctx ends. It passes each
// response to handle in order, and returns nil after the last one.
//
// An error from handle stops the query, and Query returns it unchanged. Delivery
// is at least once across calls: store the position of the last event you handled
// and continue from it with AfterPosition.
func (c *OrisunClient) Query(ctx context.Context, request *eventstore.QueryRequest, handle func(*eventstore.QueryResponse) error) error {
	if err := requireBoundary(request, "query"); err != nil {
		return err
	}
	if handle == nil {
		return NewOrisunException("A response handler is required").AddContext("operation", "query")
	}

	// Ends the call on the server when handle stops the query.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := c.client.Query(ctx, request)
	if err != nil {
		return requestException(err, "query", request.Boundary)
	}
	for {
		response, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return requestException(err, "query", request.Boundary)
		}
		if err := handle(response); err != nil {
			return err
		}
	}
}

// DryRunRule judges the events already in a boundary by a proposed rule. It saves
// nothing. It can read the whole log, so give ctx a long deadline.
func (c *OrisunClient) DryRunRule(ctx context.Context, request *eventstore.DryRunRuleRequest) (*eventstore.DryRunRuleResponse, error) {
	return tryDefinition(ctx, request, "dryRunRule", c.client.DryRunRule)
}

// PreviewView builds a proposed view from the whole log and returns its first
// rows. It saves nothing. To adopt exactly what was previewed, save the view with
// Definitions of the response as an observation.
func (c *OrisunClient) PreviewView(ctx context.Context, request *eventstore.PreviewViewRequest) (*eventstore.PreviewViewResponse, error) {
	return tryDefinition(ctx, request, "previewView", c.client.PreviewView)
}

// PreviewReaction returns the first requests that a proposed reaction would save
// now. It saves nothing. To adopt exactly what was previewed, save the reaction
// with Definitions of the response as an observation.
func (c *OrisunClient) PreviewReaction(ctx context.Context, request *eventstore.PreviewReactionRequest) (*eventstore.PreviewReactionResponse, error) {
	return tryDefinition(ctx, request, "previewReaction", c.client.PreviewReaction)
}

type boundaryRequest interface {
	comparable
	GetBoundary() string
}

type definitionRequest interface {
	boundaryRequest
	GetDefinition() string
}

func tryDefinition[Request definitionRequest, Response any](
	ctx context.Context,
	request Request,
	operation string,
	call func(context.Context, Request, ...grpc.CallOption) (*Response, error),
) (*Response, error) {
	if err := requireBoundary(request, operation); err != nil {
		return nil, err
	}
	if strings.TrimSpace(request.GetDefinition()) == "" {
		return nil, NewOrisunException("Definition is required").
			AddContext("operation", operation).
			AddContext("boundary", request.GetBoundary())
	}
	response, err := call(ctx, request)
	if err != nil {
		return nil, requestException(err, operation, request.GetBoundary())
	}
	return response, nil
}

func requireBoundary[Request boundaryRequest](request Request, operation string) error {
	var missing Request
	if request == missing {
		return NewOrisunException("Request cannot be nil").AddContext("operation", operation)
	}
	if strings.TrimSpace(request.GetBoundary()) == "" {
		return NewOrisunException("Boundary is required").AddContext("operation", operation)
	}
	return nil
}

func requestException(err error, operation, boundary string) error {
	return NewOrisunExceptionWithCause("Failed to "+operation, err).
		AddContext("operation", operation).
		AddContext("boundary", boundary).
		AddContext("statusCode", status.Code(err).String()).
		AddContext("statusDescription", status.Convert(err).Message())
}
