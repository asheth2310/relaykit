// Command relaybench load-tests a relayd server and reports delivered
// throughput and end-to-end latency percentiles.
//
// Each published payload starts with the sender's monotonic send time,
// so subscribers can measure publish -> deliver latency precisely.
package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/asheth2310/relaykit/client"
)

var start = time.Now()

func now() int64 { return int64(time.Since(start)) }

func main() {
	addr := flag.String("addr", "127.0.0.1:7400", "relayd TCP address")
	pubs := flag.Int("pubs", 4, "publisher connections")
	subs := flag.Int("subs", 4, "subscriber connections")
	size := flag.Int("size", 128, "payload bytes (min 8)")
	rate := flag.Int("rate", 0, "messages/sec per publisher (0 = unlimited)")
	dur := flag.Duration("d", 10*time.Second, "test duration")
	topic := flag.String("topic", "bench", "topic")
	flag.Parse()
	if *size < 8 {
		*size = 8
	}

	var delivered atomic.Int64
	var mu sync.Mutex
	var lat []int64
	var wg sync.WaitGroup

	stop := make(chan struct{})
	for i := 0; i < *subs; i++ {
		c, err := client.Dial(*addr)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		c.Subscribe(*topic)
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]int64, 0, 1<<16)
			for {
				c.SetReadDeadline(time.Now().Add(2 * time.Second))
				f, err := c.Next()
				if err != nil {
					break
				}
				if len(f.Data) >= 8 {
					local = append(local, now()-int64(binary.BigEndian.Uint64(f.Data)))
				}
				delivered.Add(1)
			}
			mu.Lock()
			lat = append(lat, local...)
			mu.Unlock()
		}()
	}
	time.Sleep(200 * time.Millisecond)

	var published atomic.Int64
	var pwg sync.WaitGroup
	for i := 0; i < *pubs; i++ {
		c, err := client.Dial(*addr)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		pwg.Add(1)
		go func() {
			defer pwg.Done()
			defer c.Close()
			buf := make([]byte, *size)
			// Pace in 1ms batches: send rate/1000 messages, then flush.
			perTick := 0
			var tick <-chan time.Time
			if *rate > 0 {
				perTick = *rate / 1000
				if perTick < 1 {
					perTick = 1
				}
				t := time.NewTicker(time.Millisecond)
				defer t.Stop()
				tick = t.C
			}
			for n := 0; ; n++ {
				select {
				case <-stop:
					c.Flush()
					return
				default:
				}
				if tick != nil {
					<-tick
					for k := 0; k < perTick; k++ {
						binary.BigEndian.PutUint64(buf, uint64(now()))
						c.PublishBuffered(*topic, buf)
					}
					c.Flush()
					published.Add(int64(perTick))
					continue
				}
				binary.BigEndian.PutUint64(buf, uint64(now()))
				c.PublishBuffered(*topic, buf)
				if n%64 == 0 {
					c.Flush()
				}
				published.Add(1)
			}
		}()
	}

	time.Sleep(*dur)
	close(stop)
	pwg.Wait()
	wg.Wait()

	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	pct := func(p float64) time.Duration {
		if len(lat) == 0 {
			return 0
		}
		return time.Duration(lat[int(float64(len(lat)-1)*p)])
	}
	secs := dur.Seconds()
	fmt.Printf("pubs=%d subs=%d size=%dB rate=%d/s/pub duration=%s\n", *pubs, *subs, *size, *rate, *dur)
	fmt.Printf("published:  %d (%.0f msg/s)\n", published.Load(), float64(published.Load())/secs)
	fmt.Printf("delivered:  %d (%.0f msg/s, %.1f MB/s)\n", delivered.Load(), float64(delivered.Load())/secs,
		float64(delivered.Load())*float64(*size)/secs/1e6)
	fmt.Printf("latency:    p50=%s p95=%s p99=%s max=%s\n", pct(0.50), pct(0.95), pct(0.99), pct(1.0))
}
