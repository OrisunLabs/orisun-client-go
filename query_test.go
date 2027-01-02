package orisun

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	eventstore "github.com/oexza/orisun-client-go/eventstore"
)

type queryServer struct {
	eventstore.UnimplementedEventStoreServer
	request *eventstore.QueryRequest
	ended   chan struct{}
	saveErr error
	saved   *eventstore.SaveEventsV2Request
}

func (s *queryServer) Query(request *eventstore.QueryRequest, stream grpc.ServerStreamingServer[eventstore.QueryResponse]) error {
	s.request = request
	if request.Boundary == "missing" {
		return status.Error(codes.NotFound, "no such view")
	}
	for i := int64(1); i <= 2; i++ {
		if err := stream.Send(&eventstore.QueryResponse{Response: &eventstore.QueryResponse_Event{Event: &eventstore.Event{
			EventType: "Ping", Position: &eventstore.Position{CommitPosition: i, PreparePosition: i},
		}}}); err != nil {
			return err
		}
	}
	if err := stream.Send(&eventstore.QueryResponse{Response: &eventstore.QueryResponse_ContextPosition{
		ContextPosition: &eventstore.Position{CommitPosition: 2, PreparePosition: 2},
	}}); err != nil {
		return err
	}
	if request.Follow {
		<-stream.Context().Done()
		close(s.ended)
	}
	return nil
}

func (s *queryServer) DryRunRule(_ context.Context, request *eventstore.DryRunRuleRequest) (*eventstore.DryRunRuleResponse, error) {
	if request.Definition == "{" {
		return nil, status.Error(codes.InvalidArgument, "not JSON")
	}
	return &eventstore.DryRunRuleResponse{Evaluated: 2, Rejected: 1}, nil
}

func (s *queryServer) PreviewView(context.Context, *eventstore.PreviewViewRequest) (*eventstore.PreviewViewResponse, error) {
	return &eventstore.PreviewViewResponse{Count: 3}, nil
}

func (s *queryServer) PreviewReaction(context.Context, *eventstore.PreviewReactionRequest) (*eventstore.PreviewReactionResponse, error) {
	return &eventstore.PreviewReactionResponse{Due: 4}, nil
}

func (s *queryServer) SaveEventsV2(_ context.Context, request *eventstore.SaveEventsV2Request) (*eventstore.WriteResult, error) {
	s.saved = request
	return &eventstore.WriteResult{}, s.saveErr
}

func startQueryServer(t *testing.T) (*queryServer, *OrisunClient) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	service := &queryServer{ended: make(chan struct{})}
	server := grpc.NewServer()
	eventstore.RegisterEventStoreServer(server, service)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	client, err := NewClientBuilder().WithServer("127.0.0.1", listener.Addr().(*net.TCPAddr).Port).Build()
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return service, client
}

func TestClient_Query(t *testing.T) {
	service, client := startQueryServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	var events int
	var context *eventstore.Position
	require.NoError(t, client.Query(ctx, &eventstore.QueryRequest{
		Boundary: "orders", View: &eventstore.ViewRead{Name: "open"},
	}, func(response *eventstore.QueryResponse) error {
		if response.GetEvent() != nil {
			events++
		}
		context = response.GetContextPosition()
		return nil
	}))
	require.Equal(t, 2, events)
	require.Equal(t, int64(2), context.GetCommitPosition())
	require.Equal(t, "open", service.request.View.Name)

	err := client.Query(ctx, &eventstore.QueryRequest{Boundary: "missing"}, func(*eventstore.QueryResponse) error { return nil })
	require.Equal(t, codes.NotFound, status.Code(err))
	var failure *OrisunException
	require.ErrorAs(t, err, &failure)
}

func TestClient_QueryEndsWithTheHandler(t *testing.T) {
	service, client := startQueryServer(t)
	stop := errors.New("stop")
	calls := 0
	err := client.Query(t.Context(), &eventstore.QueryRequest{Boundary: "orders", Follow: true}, func(*eventstore.QueryResponse) error {
		calls++
		return stop
	})
	require.Equal(t, stop, err)
	require.Equal(t, 1, calls)
	select {
	case <-service.ended:
	case <-time.After(10 * time.Second):
		t.Fatal("the server still follows after the handler stopped the query")
	}
}

func TestClient_TryDefinitions(t *testing.T) {
	_, client := startQueryServer(t)
	rule, err := client.DryRunRule(t.Context(), &eventstore.DryRunRuleRequest{Boundary: "orders", Definition: "{}"})
	require.NoError(t, err)
	require.Equal(t, int64(1), rule.Rejected)
	view, err := client.PreviewView(t.Context(), &eventstore.PreviewViewRequest{Boundary: "orders", Definition: "{}"})
	require.NoError(t, err)
	require.Equal(t, int64(3), view.Count)
	reaction, err := client.PreviewReaction(t.Context(), &eventstore.PreviewReactionRequest{Boundary: "orders", Definition: "{}"})
	require.NoError(t, err)
	require.Equal(t, int64(4), reaction.Due)
	_, err = client.DryRunRule(t.Context(), &eventstore.DryRunRuleRequest{Boundary: "orders", Definition: "{"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestClient_QueryValidation(t *testing.T) {
	_, client := startQueryServer(t)
	handle := func(*eventstore.QueryResponse) error { return nil }
	require.ErrorContains(t, client.Query(t.Context(), nil, handle), "Request cannot be nil")
	require.ErrorContains(t, client.Query(t.Context(), &eventstore.QueryRequest{}, handle), "Boundary is required")
	require.ErrorContains(t, client.Query(t.Context(), &eventstore.QueryRequest{Boundary: "orders"}, nil), "handler is required")
	_, err := client.PreviewView(t.Context(), nil)
	require.ErrorContains(t, err, "Request cannot be nil")
	_, err = client.PreviewReaction(t.Context(), &eventstore.PreviewReactionRequest{Boundary: "orders"})
	require.ErrorContains(t, err, "Definition is required")
}

func TestClient_SaveConflict(t *testing.T) {
	service, client := startQueryServer(t)
	save := func(code codes.Code, message string) error {
		service.saveErr = status.Error(code, message)
		_, err := client.SaveEventsV2(t.Context(), &eventstore.SaveEventsV2Request{
			Boundary: "orders", Events: []*eventstore.EventToSave{{EventType: "Pay", Data: "{}", NeedsRule: true}},
		})
		return err
	}

	err := save(codes.AlreadyExists, "OptimisticConcurrencyException:StreamVersionConflict: Expected (-1, -1), Actual (9007199254740993, 7)")
	require.True(t, service.saved.Events[0].NeedsRule)
	var conflict *OptimisticConcurrencyException
	require.ErrorAs(t, err, &conflict)
	require.Equal(t, int64(-1), conflict.ExpectedVersion())
	require.Equal(t, int64(9007199254740993), conflict.ActualVersion())
	require.Equal(t, codes.AlreadyExists, status.Code(err))
	var general *OrisunException
	require.ErrorAs(t, err, &general, "a conflict is still a client error")

	require.ErrorAs(t, save(codes.AlreadyExists, "in other words"), &conflict)
	require.Equal(t, int64(-1), conflict.ActualVersion())

	err = save(codes.FailedPrecondition, "a rule refuses it")
	conflict = nil
	require.False(t, errors.As(err, &conflict))
}
