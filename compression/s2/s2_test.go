package s2

import (
	"bytes"
	"crypto/rand"
	"strings"
	"sync"
	"testing"

	"github.com/paularlott/gossip/compression"
	"github.com/paularlott/gossip/compression/snappy"
	"github.com/stretchr/testify/require"
)

func random(n int) []byte {
	b := make([]byte, n)
	rand.Read(b)
	return b
}

var payloads = map[string]struct {
	data    []byte
	smaller bool
}{
	"empty":                     {[]byte{}, false},
	"one byte":                  {[]byte{7}, false},
	"repetitive":                {[]byte(strings.Repeat("This should compress well. ", 40)), true},
	"larger than a kept buffer": {[]byte(strings.Repeat("0123456789abcdef-", 40000)), true},
	"random":                    {random(5000), false},
	"random, larger than that":  {random(600000), false},
}

// What one of them wrote the other reads, whichever way it was compressed.
func TestReadsSnappyAndIsReadByIt(t *testing.T) {
	for name, p := range payloads {
		t.Run(name, func(t *testing.T) {
			for _, from := range []compression.Compressor{New(), snappy.New()} {
				whole, err := from.Compress(p.data)
				require.NoError(t, err)
				tried, smaller, err := compression.Try(from, p.data)
				require.NoError(t, err)
				require.Equal(t, p.smaller, smaller, from.Name())
				for _, to := range []compression.Compressor{New(), snappy.New()} {
					got, err := to.Decompress(whole)
					require.NoError(t, err, "%s to %s", from.Name(), to.Name())
					require.True(t, bytes.Equal(p.data, got), "%s to %s", from.Name(), to.Name())
					if smaller {
						require.Less(t, len(tried), len(p.data))
						got, err = to.Decompress(tried)
						require.NoError(t, err)
						require.True(t, bytes.Equal(p.data, got), "%s to %s", from.Name(), to.Name())
					}
				}
			}
		})
	}
	_, err := New().Decompress([]byte("this is not s2"))
	require.Error(t, err)
}

// The buffer is used again: a result must not change when it is.
func TestResultsAreTheirOwn(t *testing.T) {
	c := New()
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			data := bytes.Repeat([]byte{byte(g), 1, 2, 3, byte(g)}, 300)
			var results [][]byte
			for range 200 {
				got, ok, err := c.TryCompress(data)
				if err != nil || !ok {
					t.Error("not compressed", err)
					return
				}
				results = append(results, got)
				c.TryCompress(random(2000))
			}
			for _, r := range results {
				if got, err := c.Decompress(r); err != nil || !bytes.Equal(got, data) {
					t.Error("a result has changed")
					return
				}
			}
		})
	}
	wg.Wait()
}

func BenchmarkCompress(b *testing.B) {
	text := []byte(strings.Repeat("name: project, zone: home, shell: bash; ", 200))
	for _, c := range []compression.Compressor{snappy.New(), New()} {
		for name, data := range map[string][]byte{"repetitive": text, "random": random(32768)} {
			b.Run(c.Name()+"/"+name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					compression.Try(c, data)
				}
			})
		}
	}
}
