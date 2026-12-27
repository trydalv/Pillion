package main

type deliveryBatch struct {
	limit, round uint32
	keys, values [][]byte
	send         func([][]byte, [][]byte) error
}

// n is the one-based stream position across all rounds. A partial frame
// must reach the verifier before it will permit the next round to start.
func (b *deliveryBatch) add(n uint32, key, value []byte) error {
	b.keys = append(b.keys, key)
	b.values = append(b.values, value)
	if uint32(len(b.values)) < b.limit && n%b.round != 0 {
		return nil
	}
	err := b.send(b.keys, b.values)
	b.keys, b.values = nil, nil
	return err
}
