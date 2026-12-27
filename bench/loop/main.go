package main

import (
	"google.golang.org/grpc"
	"io"
	"log"
	"net"
	"sidecar.local/loop/pb"
)

type server struct{ pb.UnimplementedLoopServer }

func (server) Exchange(s grpc.BidiStreamingServer[pb.Frame, pb.Frame]) error {
	for {
		f, err := s.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err = s.Send(f); err != nil {
			return err
		}
	}
}
func main() {
	l, err := net.Listen("tcp", "127.0.0.1:7000")
	if err != nil {
		log.Fatal(err)
	}
	g := grpc.NewServer()
	pb.RegisterLoopServer(g, server{})
	log.Fatal(g.Serve(l))
}
