// Cluster test for meshsync 851. Not part of any PR.
//
//	driver <seconds to wait after an outage> <name> <broker host> <meshsync binary> [<name> <broker host> <binary>]
//
// Every MeshSync version ("side") watches the same cluster, with its own NATS server and its own stand-in for Meshery:
// a table of objects that is filled from the events and snapshots and cleaned up with the PR's own Inventory.Missing.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/meshery/meshsync/pkg/model"
	"github.com/nats-io/nats.go"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

const ns = "outage-test"

var (
	ctx   = context.Background()
	start = time.Now()
	cl    *kubernetes.Clientset
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func say(f string, a ...any) { fmt.Printf("%6.1f "+f+"\n", append([]any{time.Since(start).Seconds()}, a...)...) }

type row struct {
	uid, rv string
}
type side struct {
	name, host, bin string
	nc              *nats.Conn
	subs            []*nats.Subscription
	cmd             *exec.Cmd
	mu              sync.Mutex
	rows            map[string]row    // "apiVersion|kind|ns|name"
	dropped         map[string]string // uid -> resource version of the inventory that removed it
	wrong           []string          // removed by an inventory although the object was still there
	inventories     int
	chunks          int
	invBytes        int
}

func newer(a, b string) bool { // a at least as new as b
	x, _ := strconv.ParseUint(a, 10, 64)
	y, _ := strconv.ParseUint(b, 10, 64)
	return x >= y
}

type object struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Metadata   struct {
		Name            string `json:"name"`
		Namespace       string `json:"namespace"`
		UID             string `json:"uid"`
		ResourceVersion string `json:"resourceVersion"`
	} `json:"metadata"`
}

func (s *side) store(event string, o object) {
	k := strings.Join([]string{o.APIVersion, o.Kind, o.Metadata.Namespace, o.Metadata.Name}, "|")
	old, known := s.rows[k]
	if event == "DELETED" {
		if at, ok := s.dropped[o.Metadata.UID]; ok && !newer(at, o.Metadata.ResourceVersion) {
			s.wrong = append(s.wrong, k+" was deleted only later")
		}
		if known && old.uid == o.Metadata.UID {
			delete(s.rows, k)
		}
		return
	}
	if !known || newer(o.Metadata.ResourceVersion, old.rv) {
		s.rows[k] = row{o.Metadata.UID, o.Metadata.ResourceVersion}
	}
}

// attach is what Meshery Server does when it connects: subscribe first, then ask for a snapshot.
func (s *side) attach(ask bool) {
	sub := func(subject string, f func(event string, raw json.RawMessage)) {
		x, err := s.nc.Subscribe(subject, func(m *nats.Msg) {
			var e struct {
				EventType string
				Object    json.RawMessage
			}
			must(json.Unmarshal(m.Data, &e))
			s.mu.Lock()
			defer s.mu.Unlock()
			f(e.EventType, e.Object)
		})
		must(err)
		must(x.SetPendingLimits(-1, -1))
		s.subs = append(s.subs, x)
	}
	sub("meshery.meshsync.core", func(event string, raw json.RawMessage) {
		var o object
		if json.Unmarshal(raw, &o) == nil && o.Kind != "" {
			s.store(event, o)
		}
	})
	sub("test.snapshot", func(event string, raw json.RawMessage) {
		var l []object
		if json.Unmarshal(raw, &l) != nil {
			return
		}
		for _, o := range l {
			s.store("ADDED", o)
		}
	})
	sub(model.InventorySubject, func(_ string, raw json.RawMessage) {
		var inv model.Inventory
		must(json.Unmarshal(raw, &inv))
		s.chunks++
		s.invBytes += len(raw)
		if inv.Through == "" {
			s.inventories++
		}
		for k, r := range s.rows {
			p := strings.Split(k, "|")
			if p[0] == inv.APIVersion && p[1] == inv.Kind && inv.Missing(p[2], p[3], r.rv) {
				delete(s.rows, k)
				s.dropped[r.uid] = inv.ResourceVersion
			}
		}
	})
	must(s.nc.Flush())
	if ask {
		s.ask()
	}
}
func (s *side) ask() {
	must(s.nc.Publish("meshery.meshsync.request", []byte(`{"ObjectType":"request-payload","Request":{"Entity":"informer-store","Payload":{"Reply":"test.snapshot"}}}`)))
	must(s.nc.Flush())
}
func (s *side) detach() {
	for _, x := range s.subs {
		must(x.Unsubscribe())
	}
	s.subs = nil
	must(s.nc.Flush())
	time.Sleep(300 * time.Millisecond)
}
func (s *side) run() {
	must(os.MkdirAll("work-"+s.name, 0o755))
	log, err := os.OpenFile("log-"+s.name, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	must(err)
	s.cmd = exec.Command(s.bin)
	s.cmd.Dir, s.cmd.Stdout, s.cmd.Stderr = "work-"+s.name, log, log
	s.cmd.Env = append(os.Environ(), "DEBUG=true", "BROKER_URL="+s.host+":4222")
	must(s.cmd.Start())
}
func (s *side) stop() {
	must(s.cmd.Process.Signal(syscall.SIGTERM))
	t := time.AfterFunc(20*time.Second, func() { _ = s.cmd.Process.Kill() })
	_ = s.cmd.Wait()
	t.Stop()
}

// count returns how many ConfigMaps with this prefix the stand-in shows.
func (s *side) count(prefix string) (n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k := range s.rows {
		if strings.HasPrefix(k, "v1|ConfigMap|"+ns+"|"+prefix) {
			n++
		}
	}
	return
}

func each(n int, f func(i int)) {
	var wg sync.WaitGroup
	for w := range 20 {
		wg.Go(func() {
			for i := w; i < n; i += 20 {
				f(i)
			}
		})
	}
	wg.Wait()
}
func create(name string) {
	_, err := cl.CoreV1().ConfigMaps(ns).Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
	must(err)
}
func remove(name string) { must(cl.CoreV1().ConfigMaps(ns).Delete(ctx, name, metav1.DeleteOptions{})) }

func until(seconds int, ok func() bool) (float64, bool) {
	t := time.Now()
	for !ok() {
		if time.Since(t) > time.Duration(seconds)*time.Second {
			return time.Since(t).Seconds(), false
		}
		time.Sleep(100 * time.Millisecond)
	}
	return time.Since(t).Seconds(), true
}

// compare holds the stand-in against the cluster: shown but gone, and there but not shown.
func (s *side) compare() (stale, absent int) {
	l, err := cl.CoreV1().ConfigMaps("").List(ctx, metav1.ListOptions{})
	must(err)
	live := map[string]string{}
	for _, o := range l.Items {
		live["v1|ConfigMap|"+o.Namespace+"|"+o.Name] = string(o.UID)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, r := range s.rows {
		if strings.HasPrefix(k, "v1|ConfigMap|") && live[k] != r.uid {
			stale++
		}
	}
	for k, uid := range live {
		if s.rows[k].uid != uid {
			absent++
		}
		if at, ok := s.dropped[uid]; ok {
			s.wrong = append(s.wrong, k+" removed at "+at+" but still there")
		}
	}
	return
}

func outage(sides []*side, name string, meshsync, meshery bool, n, wait int) {
	each(n, func(i int) { create(fmt.Sprintf("%s-del-%05d", name, i)) })
	each(10, func(i int) { create(fmt.Sprintf("%s-again-%d", name, i)) })
	for _, s := range sides {
		if t, ok := until(180, func() bool { return s.count(name+"-") == n+10 }); !ok {
			say("INVALID %s %s: only %d of %d shown after %.0f s", name, s.name, s.count(name+"-"), n+10, t)
		}
	}
	for _, s := range sides {
		if meshery {
			s.detach()
		}
		if meshsync {
			s.stop()
		}
	}
	each(n, func(i int) { remove(fmt.Sprintf("%s-del-%05d", name, i)) })
	each(10, func(i int) { remove(fmt.Sprintf("%s-again-%d", name, i)); create(fmt.Sprintf("%s-again-%d", name, i)) })
	create(name + "-new")
	var wg sync.WaitGroup
	for _, s := range sides {
		wg.Go(func() {
			s.mu.Lock()
			inv, chunks := s.inventories, s.chunks
			s.mu.Unlock()
			if meshsync {
				s.run()
			}
			if meshery {
				s.attach(!meshsync)
				if meshsync {
					time.Sleep(6 * time.Second)
					s.ask()
				}
			}
			tNew, okNew := until(wait, func() bool { return s.count(name+"-new") == 1 })
			tGone, okGone := until(wait, func() bool { return s.count(name+"-del-") == 0 })
			time.Sleep(3 * time.Second)
			stale, absent := s.compare()
			s.mu.Lock()
			defer s.mu.Unlock()
			say("RESULT %-14s %-6s deleted=%d still shown=%d | gone after %.1f s (%v) | new one after %.1f s (%v) | whole cluster: stale=%d missing=%d | inventories=%d messages=%d | wrongly removed=%d",
				name, s.name, n, countLocked(s, name+"-del-"), tNew+tGone, okGone, tNew, okNew, stale, absent, s.inventories-inv, s.chunks-chunks, len(s.wrong))
		})
	}
	wg.Wait()
}
func countLocked(s *side, prefix string) (n int) {
	for k := range s.rows {
		if strings.HasPrefix(k, "v1|ConfigMap|"+ns+"|"+prefix) {
			n++
		}
	}
	return
}

// churn creates, updates, deletes and recreates objects while Meshery leaves and comes back again and again.
func churn(sides []*side, seconds int) {
	stop := time.Now().Add(time.Duration(seconds) * time.Second)
	var ops sync.WaitGroup
	total := make([]int, 20)
	for w := range 20 {
		ops.Go(func() {
			there := map[int]bool{}
			for time.Now().Before(stop) {
				i := rand.IntN(40)
				name := fmt.Sprintf("churn-%02d-%02d", w, i)
				switch {
				case !there[i]:
					create(name)
					there[i] = true
				case rand.IntN(2) == 0:
					remove(name)
					there[i] = false
				default:
					_, err := cl.CoreV1().ConfigMaps(ns).Update(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}, Data: map[string]string{"k": strconv.Itoa(rand.Int())}}, metav1.UpdateOptions{})
					must(err)
				}
				total[w]++
			}
		})
	}
	for _, s := range sides {
		ops.Go(func() {
			for time.Now().Before(stop) {
				s.detach()
				time.Sleep(1500 * time.Millisecond)
				s.attach(true)
				time.Sleep(time.Second + time.Duration(rand.IntN(1500))*time.Millisecond)
			}
		})
	}
	ops.Wait()
	sum := 0
	for _, n := range total {
		sum += n
	}
	time.Sleep(5 * time.Second)
	for _, s := range sides {
		s.ask() // one snapshot in a quiet cluster, as after any later reconnect
	}
	time.Sleep(20 * time.Second)
	for _, s := range sides {
		stale, absent := s.compare()
		s.mu.Lock()
		say("RESULT churn          %-6s %d changes in %d s | whole cluster: stale=%d missing=%d | inventories=%d, removed by them=%d | wrongly removed=%d %v",
			s.name, sum, seconds, stale, absent, s.inventories, len(s.dropped), len(s.wrong), s.wrong[:min(3, len(s.wrong))])
		s.mu.Unlock()
	}
}

func main() {
	wait, err := strconv.Atoi(os.Args[1])
	must(err)
	cfg, err := clientcmd.BuildConfigFromFlags("", os.Getenv("KUBECONFIG"))
	must(err)
	cfg.QPS, cfg.Burst = 1000, 1000
	cl = kubernetes.NewForConfigOrDie(cfg)
	_, err = cl.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{})
	must(err)
	var sides []*side
	for a := os.Args[2:]; len(a) >= 3; a = a[3:] {
		s := &side{name: a[0], host: a[1], bin: a[2], rows: map[string]row{}, dropped: map[string]string{}}
		s.nc, err = nats.Connect("nats://"+s.host+":4222", nats.MaxReconnects(-1))
		must(err)
		s.attach(false)
		s.run()
		sides = append(sides, s)
	}
	outage(sides, "control", false, false, 20, wait)
	outage(sides, "meshsync-down", true, false, 20, wait)
	outage(sides, "meshery-down", false, true, 20, wait)
	outage(sides, "both-down", true, true, 20, wait)
	if os.Getenv("LONG") != "" {
		outage(sides, "many", true, true, 4500, wait) // above 2000 objects an inventory takes several messages
		churn(sides, 60)
	}
	for _, s := range sides {
		s.stop()
		say("TOTAL %s: %d inventories in %d messages, %d kB", s.name, s.inventories, s.chunks, s.invBytes/1024)
	}
}
