package main

import (
	"io"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"sidecar.local/loop/pb"
)

type pending struct {
	receipt *pb.Receipt
	result  <-chan error
}

// Receive and send independently. The single sender preserves submission order.
// Any failed record aborts the benchmark rather than counting partial success.
func (srv server) Publish(s grpc.BidiStreamingServer[pb.Frame, pb.Receipt]) error {
	if srv.produce == nil {
		return status.Error(codes.FailedPrecondition, "no producer")
	}
	queue := make(chan pending, 128)
	read := make(chan error, 1)
	go func() {
		defer close(queue)
		var next uint32
		for {
			f, err := s.Recv()
			if err != nil {
				read <- err
				return
			}
			n := len(f.Records)
			if f.Sequence != next || n == 0 || n > 1024 || f.SchemaId == 0 {
				read <- status.Error(codes.InvalidArgument, "invalid frame")
				return
			}
			result := publishBatch(s.Context(), srv.produce, next, f.SchemaId, f.Records)
			select {
			case queue <- pending{&pb.Receipt{Sequence: next, Count: uint32(n)}, result}:
			case <-s.Context().Done():
				return
			}
			next += uint32(n)
		}
	}()
	for p := range queue {
		select {
		case err := <-p.result:
			if err != nil {
				return status.Errorf(codes.Unavailable, "produce: %v", err)
			}
		case <-s.Context().Done():
			return s.Context().Err()
		}
		if err := s.Send(p.receipt); err != nil {
			return err
		}
	}
	select {
	case err := <-read:
		if err == io.EOF {
			return nil
		}
		return err
	case <-s.Context().Done():
		return s.Context().Err()
	}
}
