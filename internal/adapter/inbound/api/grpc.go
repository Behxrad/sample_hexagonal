package api

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"

	"192.168.100.6/coreinno/common.git/errs"
	"192.168.100.6/coreinno/proto_common.git/gen/common/v1"
	"192.168.100.6/coreinno/proto_common.git/gen/sample/inventory/v1"
	inbound_headers "192.168.100.6/coreinno/proto_common.git/model/common/v1"
	"192.168.100.6/coreinno/proto_common.git/rpc_util"
	"github.com/Behxrad/sample_hexagonal/configs"
	"github.com/Behxrad/sample_hexagonal/internal/port/inbound/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

type GRPCServer struct {
	inventory.UnimplementedProductServiceServer
	gs *grpc.Server
	ps api.ProductService
}

func NewGRPCServer(service api.ProductService) GRPCServer {
	g := GRPCServer{
		ps: service,
	}
	sr := grpc.NewServer(grpc.ChainUnaryInterceptor(rpc_util.PanicRecoveryInterceptor(),
		rpc_util.ErrorResponseInterceptor(ErrorToMetadataMapper), rpc_util.SuccessResponseInterceptor(),
		PrintRequestMetadataFromContextInterceptor))
	inventory.RegisterProductServiceServer(sr, g)
	reflection.Register(sr)
	g.gs = sr
	return g
}

func (s GRPCServer) Serve(ctx context.Context) error {
	go func() {
		lis, err := net.Listen("tcp", fmt.Sprintf("%s:%d", configs.ApplicationConfigs.GRPCHost,
			configs.ApplicationConfigs.GRPCPort))
		if err != nil {
			log.Fatalf("failed to serve: %v", err)
		}
		if err := s.gs.Serve(lis); err != nil {
			log.Fatalf("failed to serve: %v", err)
		}
	}()
	return nil
}

func PrintRequestMetadataFromContextInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	fromContext, ok := inbound_headers.RequestMetadataFromContext(ctx)
	if !ok {
		fmt.Println("inbound_headers.RequestMetadataFromContext")
	} else {
		fmt.Printf("inbound_headers.RequestMetadataFromContext: %+v\n", fromContext)
	}

	return handler(ctx, req)
}

func ErrorToMetadataMapper(err error) *common.ResponseMetadata {
	var serviceError *errs.Error
	var code inbound_headers.StatusCode
	if ok := errors.As(err, &serviceError); ok {
		switch serviceError.Code.LeftmostDigit() {
		case 4:
			code = inbound_headers.StatusClientFailure
		case 5:
			code = inbound_headers.StatusServerFailure
		case 6:
		default:
			code = inbound_headers.StatusUnknown
		}
	}
	return &common.ResponseMetadata{
		StatusCode:   uint32(code),
		TraceMessage: err.Error(),
	}
}

func (s GRPCServer) Close(ctx context.Context) error {
	log.Println("grpc server closed")
	s.gs.GracefulStop()
	return nil
}

func (s GRPCServer) CreateProduct(ctx context.Context, cmd *inventory.CreateProductRequest) (*inventory.CreateProductResponse, error) {
	r, err := s.ps.AddProduct(ctx, api.AddProductCommand{
		MetaData: inbound_headers.FromProto(cmd.Metadata),
		Product: api.Product{
			Count: uint16(cmd.Count), //nolint
			Price: uint32(cmd.Price), //nolint
			Name:  cmd.Name,
		}})
	if err != nil {
		return nil, err
	}
	return &inventory.CreateProductResponse{
		Metadata: r.MetaData.ToProto(),
		Id:       r.ID,
	}, nil
}

func (s GRPCServer) GetProducts(ctx context.Context, qry *inventory.GetProductsRequest) (*inventory.GetProductsResponse, error) {
	r, err := s.ps.ListProducts(ctx, api.ListProductsQuery{
		MetaData: inbound_headers.FromProto(qry.Metadata),
	})
	if err != nil {
		return nil, err
	}

	return &inventory.GetProductsResponse{
		Metadata: r.MetaData.ToProto(),
		Products: func() []*inventory.Product {
			products := make([]*inventory.Product, 0)
			for _, p := range r.Products {
				products = append(products, &inventory.Product{
					Id:    p.ID,
					Count: int32(p.Count),
					Price: int64(p.Price),
					Name:  p.Name,
				})
			}
			return products
		}()}, nil
}
