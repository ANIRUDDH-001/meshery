// Test observer for meshsync 824/839, not part of any PR.
//
//	observer <nats-url> <want>   counts the distinct load-* objects that arrive on the event stream. It stops when all
//	                             arrived, or when nothing new came for 8 s, and prints what is missing per kind.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
)

func main() {
	want, _ := strconv.Atoi(os.Args[2])
	nc, err := nats.Connect(os.Args[1], nats.MaxReconnects(-1), nats.RetryOnFailedConnect(true))
	if err != nil {
		panic(err)
	}
	var mu sync.Mutex
	seen, kinds, events := map[string]bool{}, map[string]int{}, 0
	var first, last time.Time
	sub, err := nc.Subscribe("meshery.meshsync.core", func(m *nats.Msg) {
		var e struct {
			EventType string
			Object    struct {
				Kind     string
				Metadata struct{ Name string }
			}
		}
		if json.Unmarshal(m.Data, &e) != nil || !strings.HasPrefix(e.Object.Metadata.Name, "load-") {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		events++
		if k := e.Object.Kind + "/" + e.Object.Metadata.Name; !seen[k] {
			seen[k] = true
			kinds[e.Object.Kind]++
			if first.IsZero() {
				first = time.Now()
			}
			last = time.Now()
		}
	})
	if err != nil {
		panic(err)
	}
	_ = sub.SetPendingLimits(-1, -1) // never drop on this side
	start := time.Now()
	for time.Since(start) < 90*time.Second {
		time.Sleep(200 * time.Millisecond)
		mu.Lock()
		done := len(seen) >= want || (!last.IsZero() && time.Since(last) > 8*time.Second)
		mu.Unlock()
		if done {
			break
		}
	}
	mu.Lock()
	defer mu.Unlock()
	var out []string
	for k, n := range kinds {
		out = append(out, fmt.Sprintf("%s=%d", k, n))
	}
	sort.Strings(out)
	dropped, _ := sub.Dropped()
	fmt.Printf("arrived %d of %d, missing %d, in %.1f s (events %d, observer dropped %d) %s\n", len(seen), want, want-len(seen), last.Sub(first).Seconds(), events, dropped, strings.Join(out, " "))
}
