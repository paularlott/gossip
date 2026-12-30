// Package s2 compresses messages with S2, an extension of Snappy: faster, and smaller for
// messages that repeat themselves. A node with it and one with compression/snappy read each
// other's messages, so a cluster can be changed over one node at a time.
package s2

import (
	"bytes"
	"sync"

	"github.com/klauspost/compress/s2"
	"github.com/paularlott/gossip/compression"
)

type S2Compressor struct{}

func New() *S2Compressor {
	return &S2Compressor{}
}

func (s *S2Compressor) Name() string {
	return "s2"
}

// encode is s2.Encode, which its author has deprecated in favour of the MinLZ format, and
// may remove. s2.EncodeSnappy can take its place: every node reads that too. MinLZ can't
// until all nodes read it.
func encode(dst, data []byte) []byte {
	return s2.Encode(dst, data) //nolint:staticcheck
}

func (s *S2Compressor) Compress(data []byte) ([]byte, error) {
	return encode(nil, data), nil
}

// maxPooled is the largest buffer that is kept for the next message.
const maxPooled = 256 << 10

var buffers = sync.Pool{New: func() any { return new([]byte) }}

// TryCompress compresses into a buffer that is used again. S2 soon gives up on data that
// doesn't compress, so that most of the time went into the buffer. To estimate first whether
// it will is no gain: that takes as long as compressing.
func (s *S2Compressor) TryCompress(data []byte) ([]byte, bool, error) {
	buf := buffers.Get().(*[]byte)
	defer func() {
		if cap(*buf) <= maxPooled {
			buffers.Put(buf)
		}
	}()
	if n := s2.MaxEncodedLen(len(data)); n > cap(*buf) {
		*buf = make([]byte, n)
	}
	compressed := encode((*buf)[:cap(*buf)], data)
	if len(compressed) >= len(data) {
		return nil, false, nil
	}
	return bytes.Clone(compressed), true, nil
}

func (s *S2Compressor) Decompress(data []byte) ([]byte, error) {
	return s2.Decode(nil, data)
}

var _ compression.TryCompressor = (*S2Compressor)(nil)
