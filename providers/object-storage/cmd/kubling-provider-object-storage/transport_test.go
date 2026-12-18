package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	grpcfeatures "github.com/kubling-community/kubling-grpc/sdk-go/features"
	kublingv1 "github.com/kubling-community/kubling-grpc/sdk-go/kubling/v1"
	"github.com/kubling-community/kubling-providers/providers/object-storage/internal/catalog"
	"github.com/kubling-community/kubling-providers/providers/object-storage/internal/config"
	objectprovider "github.com/kubling-community/kubling-providers/providers/object-storage/internal/provider"
	providerv1 "github.com/kubling-community/kubling-providers/sdk-go/kubling/provider/v1"
	providersdk "github.com/kubling-community/kubling-providers/sdk-go/provider"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

func TestGRPCInsertReceiveMessageLimit(t *testing.T) {
	tests := []struct {
		name             string
		messageBytes     int
		blobBytes        int
		batch            bool
		maxObjectBytes   uint64
		compressed       bool
		wantCode         codes.Code
		wantHandlerCalls int32
	}{
		{name: "default accepts small blob", blobBytes: 3 * 1024 * 1024, wantHandlerCalls: 1},
		{name: "default rejects large blob", blobBytes: 7_200_000, wantCode: codes.ResourceExhausted},
		{name: "file size budget leaves no protobuf margin", messageBytes: 16 * 1024 * 1024, blobBytes: 16 * 1024 * 1024, wantCode: codes.ResourceExhausted},
		{name: "configured accepts 7200000 bytes", messageBytes: 32 * 1024 * 1024, blobBytes: 7_200_000, wantHandlerCalls: 1},
		{name: "configured accepts 16 MiB", messageBytes: 32 * 1024 * 1024, blobBytes: 16 * 1024 * 1024, wantHandlerCalls: 1},
		{name: "configured rejects excess", messageBytes: 32 * 1024 * 1024, blobBytes: 32 * 1024 * 1024, wantCode: codes.ResourceExhausted},
		{name: "batch budget covers all objects", messageBytes: 1536 * 1024, blobBytes: 1024 * 1024, batch: true, wantCode: codes.ResourceExhausted},
		{name: "compressed excess is rejected", blobBytes: 7_200_000, compressed: true, wantCode: codes.ResourceExhausted},
		{name: "object limit remains independent", messageBytes: 32 * 1024 * 1024, blobBytes: 2 * 1024 * 1024, maxObjectBytes: 1024 * 1024, wantCode: codes.ResourceExhausted, wantHandlerCalls: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			section := ""
			if test.messageBytes != 0 {
				section = fmt.Sprintf("grpc:\n  maxReceiveMessageBytes: %d\n", test.messageBytes)
			}
			path, root := writeTransportConfig(t, section)
			configuration, err := config.Load(path)
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if test.maxObjectBytes != 0 {
				configuration.Lobs.MaxBytes = test.maxObjectBytes
			}
			client, service := transportClient(t, configuration)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			opened, err := client.OpenConnection(ctx, &providerv1.OpenConnectionRequest{})
			if err != nil {
				t.Fatalf("OpenConnection() error = %v", err)
			}
			keys := []string{"synthetic.bin"}
			if test.batch {
				keys = append(keys, "second.bin")
			}
			content := bytes.Repeat([]byte{0x00, 0x7f, 0x80, 0xff}, test.blobBytes/4)
			request := &providerv1.InsertRequest{
				ConnectionId: opened.GetConnectionId(),
				Entity:       &providerv1.EntityReference{Namespace: "media", Name: catalog.ObjectsTable},
				Rows: &providerv1.TupleBatch{
					Fields: []*providerv1.Field{{Name: catalog.KeyColumn}, {Name: catalog.ContentColumn}, {Name: catalog.MetadataColumn}},
				},
			}
			for _, key := range keys {
				request.Rows.Tuples = append(request.Rows.Tuples, &providerv1.Tuple{Values: []*kublingv1.Value{
					{Kind: &kublingv1.Value_StringValue{StringValue: key}},
					{Kind: &kublingv1.Value_BlobValue{BlobValue: &kublingv1.BlobValue{Data: content}}},
					{Kind: &kublingv1.Value_JsonValue{JsonValue: `{"test":"grpc-receive-limit"}`}},
				}})
			}
			messageBytes := proto.Size(request)
			tooLarge := messageBytes > configuration.GRPC.MaxReceiveMessageBytes
			if tooLarge != (test.wantHandlerCalls == 0) {
				t.Fatalf("unexpected fixture: request=%d bytes, limit=%d", messageBytes, configuration.GRPC.MaxReceiveMessageBytes)
			}
			var callOptions []grpc.CallOption
			if test.compressed {
				callOptions = append(callOptions, grpc.UseCompressor(gzip.Name))
			}
			inserted, err := client.Insert(ctx, request, callOptions...)
			if status.Code(err) != test.wantCode {
				t.Fatalf("Insert() error = %v, want %s", err, test.wantCode)
			}
			if got := service.insertCalls.Load(); got != test.wantHandlerCalls {
				t.Fatalf("Insert handler calls = %d, want %d", got, test.wantHandlerCalls)
			}
			if test.wantCode != codes.OK {
				for _, key := range keys {
					_, statErr := os.Stat(filepath.Join(root, "media", key))
					if !errors.Is(statErr, os.ErrNotExist) {
						t.Fatalf("rejected request wrote object %q: Stat() error = %v", key, statErr)
					}
				}
				if tooLarge && !strings.Contains(status.Convert(err).Message(), "larger than max") {
					t.Fatalf("expected a transport rejection, got %v", err)
				}
				if !tooLarge && !strings.Contains(status.Convert(err).Message(), "object size limit") {
					t.Fatalf("expected an object size rejection, got %v", err)
				}
				return
			}
			if inserted.GetAffectedRows() != uint64(len(keys)) {
				t.Fatalf("Insert() affected rows = %d", inserted.GetAffectedRows())
			}
			for _, key := range keys {
				assertContentOverGRPC(t, ctx, client, opened.GetConnectionId(), key, content)
			}
		})
	}
}

func TestRunRejectsInvalidGRPCLimitBeforeOpeningBackendOrListener(t *testing.T) {
	for _, value := range []string{"0", "-1", "268435457", "18446744073709551616"} {
		t.Run(value, func(t *testing.T) {
			path, root := writeTransportConfig(t, "grpc:\n  maxReceiveMessageBytes: "+value+"\n")
			err := run("invalid-listen-address", path, runOptions{})
			if err == nil || !strings.Contains(err.Error(), "grpc.maxReceiveMessageBytes") {
				t.Fatalf("run() error = %v, want invalid gRPC limit", err)
			}
			if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("backend initialized before validation: Stat() error = %v", err)
			}
		})
	}
}

func writeTransportConfig(t *testing.T, section string) (string, string) {
	t.Helper()
	directory := t.TempDir()
	root := filepath.Join(directory, "objects")
	path := filepath.Join(directory, "provider.yaml")
	document := fmt.Sprintf(`%s
lobs:
  maxBytes: 5368709120
  maxChunkBytes: 65536
  retention: 5m
backends:
  local:
    type: filesystem
    root: %q
    createDirectories: true
buckets:
  media: {backend: local, name: media}
`, section, root)
	if err := os.WriteFile(path, []byte(document), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path, root
}

type observedService struct {
	providerv1.ProviderServiceServer
	insertCalls atomic.Int32
}

func (s *observedService) Insert(ctx context.Context, request *providerv1.InsertRequest) (*providerv1.InsertResponse, error) {
	s.insertCalls.Add(1)
	return s.ProviderServiceServer.Insert(ctx, request)
}

func transportClient(t *testing.T, configuration config.Config) (providerv1.ProviderServiceClient, *observedService) {
	t.Helper()
	compiled, err := catalog.Compile(configuration)
	if err != nil {
		t.Fatalf("Compile() error = %v", err)
	}
	stores, err := buildStores(context.Background(), configuration)
	if err != nil {
		t.Fatalf("buildStores() error = %v", err)
	}
	implementation, err := objectprovider.New(configuration, compiled, stores)
	if err != nil {
		_ = closeStores(stores)
		t.Fatalf("New() error = %v", err)
	}
	service := providersdk.NewServer(implementation)
	observed := &observedService{ProviderServiceServer: service}
	server := newGRPCServer(configuration.GRPC, observed)
	listener := bufconn.Listen(1024 * 1024)
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
		<-serveDone
		_ = service.Close(context.Background())
		_ = implementation.Close()
	})
	connection, err := grpc.NewClient(
		"passthrough:///object-storage-transport-test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(64*1024*1024)),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient() error = %v", err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	return providerv1.NewProviderServiceClient(connection), observed
}

func assertContentOverGRPC(t *testing.T, ctx context.Context, client providerv1.ProviderServiceClient, connectionID string, key string, want []byte) {
	t.Helper()
	query, err := client.Query(ctx, &providerv1.QueryRequest{
		ConnectionId: connectionID,
		Entity:       &providerv1.EntityReference{Namespace: "media", Name: catalog.ObjectsTable},
		Projections: []*providerv1.Projection{{Expression: &providerv1.Expression{Kind: &providerv1.Expression_Field{
			Field: &providerv1.FieldReference{Name: catalog.ContentColumn},
		}}}},
		Filter: &providerv1.Expression{Kind: &providerv1.Expression_Comparison{Comparison: &providerv1.ComparisonExpression{
			Operator: providerv1.ComparisonOperator_COMPARISON_OPERATOR_EQUAL,
			Left: &providerv1.Expression{Kind: &providerv1.Expression_Field{
				Field: &providerv1.FieldReference{Name: catalog.KeyColumn},
			}},
			Right: &providerv1.Expression{Kind: &providerv1.Expression_Literal{Literal: &providerv1.Literal{
				Value: &kublingv1.Value{Kind: &kublingv1.Value_StringValue{StringValue: key}},
			}}},
		}}},
		AcceptedFeatures: []string{grpcfeatures.LobReadV1},
	})
	if err != nil {
		t.Fatalf("Query() error = %v", err)
	}
	response, err := query.Recv()
	if err != nil {
		t.Fatalf("Query().Recv() error = %v", err)
	}
	tuples := response.GetBatch().GetTuples()
	if len(tuples) != 1 || len(tuples[0].GetValues()) != 1 {
		t.Fatalf("expected one content reference, got %+v", response)
	}
	reference := tuples[0].GetValues()[0].GetLobReference()
	if reference == nil || reference.GetSizeBytes() != uint64(len(want)) {
		t.Fatalf("LOB reference = %+v", reference)
	}
	if _, err := query.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("final Query().Recv() error = %v", err)
	}
	stream, err := client.ReadLob(ctx, &providerv1.ReadLobRequest{
		ConnectionId: connectionID, LobId: reference.GetLobId(), MaxChunkBytes: 65536,
	})
	if err != nil {
		t.Fatalf("ReadLob() error = %v", err)
	}
	offset := 0
	ended := false
	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("ReadLob().Recv() error = %v", err)
		}
		end := offset + len(chunk.GetData())
		if ended || chunk.GetOffset() != uint64(offset) || end > len(want) ||
			len(chunk.GetData()) > 65536 || !bytes.Equal(chunk.GetData(), want[offset:end]) {
			t.Fatalf("LOB content mismatch at offset %d", offset)
		}
		offset = end
		ended = chunk.GetEndOfRead()
	}
	if !ended || offset != len(want) {
		t.Fatalf("LOB read ended=%t, bytes=%d, want %d", ended, offset, len(want))
	}
}
