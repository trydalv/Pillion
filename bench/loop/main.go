package main

import (
	"google.golang.org/grpc"
	"io"
	"log"
	"net"
	"os"
	"sidecar.local/loop/pb"
)

type server struct {
	pb.UnimplementedLoopServer
	produce submit
	client  string
}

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
	var srv server
	if os.Args[1] == "worker" {
		srv.client = "worker"
	} else if os.Args[1] != "loop" {
		send, closeProducer := openProducer(os.Args[1])
		defer closeProducer()
		srv.produce = send
		srv.client = os.Args[1]
	}
	pb.RegisterLoopServer(g, srv)
	log.Fatal(g.Serve(l))
}
