package compression

// Compressor decouples message compression from the implementation.
// Concrete implementations live in sub-packages:
//
//   - compression/snappy
//   - compression/s2, which also reads what snappy wrote, and the other way round
type Compressor interface {
	Name() string
	Compress(data []byte) ([]byte, error)
	Decompress(data []byte) ([]byte, error)
}

// TryCompressor is a Compressor that can tell when compressing gained nothing, without the
// cost of returning a result that is then thrown away. Implementing it is optional.
type TryCompressor interface {
	Compressor

	// TryCompress returns the compressed data, or false if it would not be smaller than data.
	TryCompress(data []byte) ([]byte, bool, error)
}

// Try compresses data with c. It returns false if that would not make it smaller: send data
// as it is then.
func Try(c Compressor, data []byte) ([]byte, bool, error) {
	if t, ok := c.(TryCompressor); ok {
		return t.TryCompress(data)
	}
	compressed, err := c.Compress(data)
	if err != nil || len(compressed) >= len(data) {
		return nil, false, err
	}
	return compressed, true, nil
}
