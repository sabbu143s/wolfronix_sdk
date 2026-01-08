package client

import (
	"context"
	"io"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata" // NEW: Needed for Headers
	pb "github.com/sabbu143s/wolfronix_sdk/api/proto/v1"
)

// WolfronixClient is the struct developers will use
type WolfronixClient struct {
	grpcClient pb.WolfronixMiddlewareClient
	conn       *grpc.ClientConn
	apiKey     string // NEW: Store the API Key
}

// NewClient connects to the Wolfronix Server with an API Key
func NewClient(serverAddress, apiKey string) (*WolfronixClient, error) {
	conn, err := grpc.Dial(serverAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &WolfronixClient{
		grpcClient: pb.NewWolfronixMiddlewareClient(conn),
		conn:       conn,
		apiKey:     apiKey,
	}, nil
}

// Close closes the connection
func (c *WolfronixClient) Close() {
	c.conn.Close()
}

// UploadFile handles the secure upload stream
func (c *WolfronixClient) UploadFile(filename string, content []byte, userPub, serverPub string) (string, string, error) {
	// 1. Create Context
	ctx := context.Background()
	
	// 2. Inject API Key into Headers (Metadata)
	ctx = metadata.AppendToOutgoingContext(ctx, "x-api-key", c.apiKey)
	
	// 3. Set Timeout
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	// 4. Start Stream
	stream, err := c.grpcClient.SecureUpload(ctx)
	if err != nil {
		return "", "", err
	}

	// 5. Send Metadata
	err = stream.Send(&pb.UploadChunk{
		Payload: &pb.UploadChunk_Meta{
			Meta: &pb.MetaInfo{
				Filename:        filename,
				UserPublicKey:   userPub,
				ServerPublicKey: serverPub,
				UserRole:        "Admin", 
			},
		},
	})
	if err != nil {
		return "", "", err
	}

	// 6. Send Content
	err = stream.Send(&pb.UploadChunk{
		Payload: &pb.UploadChunk_Content{
			Content: content,
		},
	})
	if err != nil {
		return "", "", err
	}

	// 7. Get Response
	res, err := stream.CloseAndRecv()
	if err != nil {
		return "", "", err
	}

	return res.ProdId, res.DevId, nil
}

// DownloadFile handles the secure download request
func (c *WolfronixClient) DownloadFile(filename, role, userPriv, serverPriv string) (string, error) {
	// 1. Create Context with API Key
	ctx := context.Background()
	ctx = metadata.AppendToOutgoingContext(ctx, "x-api-key", c.apiKey)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	// 2. Start Stream
	stream, err := c.grpcClient.SecureDownload(ctx, &pb.ReadRequest{
		Filename:         filename,
		UserRole:         role,
		UserPrivateKey:   userPriv,
		ServerPrivateKey: serverPriv,
	})
	if err != nil {
		return "", err
	}

	// 3. Receive Data
	fullContent := ""
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return "", err
		}
		fullContent += string(chunk.Content)
	}
	return fullContent, nil
}
