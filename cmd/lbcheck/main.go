// Command lbcheck verifies that a load balancer routes Weave's WebSocket
// redirect flow correctly. Run it against ANY deployment:
//
//	go run ./cmd/lbcheck -url http://127.0.0.1:8080 -runs 100 -docs 10
//
// Why this exists. A document lives on exactly ONE instance (its owner). If a
// client lands on another instance, that instance answers with a "redirect"
// message and sets a cookie "weave_instance=<owner>", and the client reconnects
// to the SAME url. The balancer must read that cookie and send the retry to the
// named instance. If it does not, the retry lands on a random instance and the
// client can bounce between non-owners. This tool plays a browser (with a
// cookie jar), does that dance many times, and counts how often it fails.
//
// It registers one throw-away user and creates -docs documents, so it needs
// authentication enabled on the target. It authenticates the upgrade with an
// Authorization header (non-browser clients may), which keeps it clear of the
// per-user ticket limit; routing does not depend on how the upgrade authenticates.
package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type envelope struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

type outcome struct {
	redirected  bool
	owner       string // instance named by the redirect
	cookieOK    bool   // the redirect response set weave_instance=<owner>
	retryFailed bool   // the retry did NOT end in a sync (bounced again, or failed)
	first       string // X-Served-By of the first attempt ("" if the balancer does not set it)
	final       string
	err         error
}

func main() {
	base := flag.String("url", "http://127.0.0.1:8080", "load balancer base URL")
	runs := flag.Int("runs", 100, "measured connection attempts")
	docs := flag.Int("docs", 10, "documents to spread the attempts over (max 20: the API creation limit)")
	workers := flag.Int("workers", 4, "parallel clients")
	requireSticky := flag.Bool("require-sticky", false, "exit 1 if any redirected client failed to reach the owner on retry")
	flag.Parse()

	if *docs < 1 || *docs > 20 {
		fatalf("-docs must be 1..20")
	}
	token := register(*base)
	ids := make([]string, *docs)
	for i := range ids {
		ids[i] = createDoc(*base, token, fmt.Sprintf("lbcheck %d", i))
	}

	// Warm-up: the FIRST connection to a document wins its ownership lease on
	// whichever instance the balancer picked. Do it once per document so the
	// measured runs see a fixed owner.
	for _, id := range ids {
		if _, err := connectOnce(*base, token, id, nil); err != nil {
			fatalf("warm-up %s: %v", id, err)
		}
	}

	results := make([]outcome, *runs)
	var wg sync.WaitGroup
	jobs := make(chan int)
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				results[i] = oneRun(*base, token, ids[i%len(ids)])
			}
		}()
	}
	for i := 0; i < *runs; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()

	var errs, redirected, cookieOK, retryFailed int
	served := map[string]int{}
	for _, r := range results {
		switch {
		case r.err != nil:
			errs++
			continue
		}
		if r.redirected {
			redirected++
			if r.cookieOK {
				cookieOK++
			}
			if r.retryFailed {
				retryFailed++
			}
		}
		if r.first != "" {
			served[r.first]++
		}
	}
	ok := *runs - errs
	fmt.Printf("attempts:                      %d (errors: %d)\n", *runs, errs)
	fmt.Printf("landed on the owner first try: %d (%.0f%%)\n", ok-redirected, pct(ok-redirected, ok))
	fmt.Printf("redirected to the owner:       %d (%.0f%%)\n", redirected, pct(redirected, ok))
	if redirected > 0 {
		fmt.Printf("  redirect set the cookie:     %d of %d\n", cookieOK, redirected)
		fmt.Printf("  retry reached the owner:     %d of %d (%.0f%%)\n", redirected-retryFailed, redirected, pct(redirected-retryFailed, redirected))
		fmt.Printf("  retry FAILED (bounced):      %d of %d\n", retryFailed, redirected)
	}
	if len(served) > 0 {
		var names []string
		for n := range served {
			names = append(names, n)
		}
		sort.Strings(names)
		var parts []string
		for _, n := range names {
			parts = append(parts, fmt.Sprintf("%s=%d", n, served[n]))
		}
		fmt.Printf("first attempts served by:      %s\n", strings.Join(parts, " "))
	}
	if *requireSticky && (retryFailed > 0 || errs > 0) {
		fmt.Println("RESULT: FAIL (stickiness is not working)")
		os.Exit(1)
	}
}

func pct(a, b int) float64 {
	if b == 0 {
		return 0
	}
	return 100 * float64(a) / float64(b)
}

func fatalf(f string, a ...any) { fmt.Fprintf(os.Stderr, "lbcheck: "+f+"\n", a...); os.Exit(2) }

// oneRun is one browser: fresh cookie jar, connect, follow a redirect if told to.
func oneRun(base, token, doc string) outcome {
	jar, _ := cookiejar.New(nil)
	o := outcome{}
	first, err := connectOnce(base, token, doc, jar)
	if err != nil {
		o.err = err
		return o
	}
	o.first = first.served
	if first.msg != "redirect" {
		return o
	}
	o.redirected = true
	var p struct {
		Instance string `json:"instance"`
	}
	json.Unmarshal(first.payload, &p)
	o.owner = p.Instance
	u, _ := url.Parse(base)
	for _, c := range jar.Cookies(u) {
		if c.Name == "weave_instance" && c.Value == p.Instance {
			o.cookieOK = true
		}
	}
	second, err := connectOnce(base, token, doc, jar) // the retry, to the SAME url
	if err != nil || second.msg != "sync" {
		o.retryFailed = true
		return o
	}
	o.final = second.served
	return o
}

type attempt struct {
	msg     string
	payload json.RawMessage
	served  string
}

// connectOnce dials the balancer, reads the first message and hangs up.
func connectOnce(base, token, doc string, jar http.CookieJar) (attempt, error) {
	wsURL := "ws" + strings.TrimPrefix(base, "http") + "/ws?doc=" + url.QueryEscape(doc)
	d := websocket.Dialer{HandshakeTimeout: 5 * time.Second, Jar: jar}
	conn, resp, err := d.Dial(wsURL, http.Header{"Authorization": {"Bearer " + token}})
	if err != nil {
		code := 0
		if resp != nil {
			code = resp.StatusCode
		}
		return attempt{}, fmt.Errorf("dial: %v (status %d)", err, code)
	}
	defer conn.Close()
	a := attempt{served: resp.Header.Get("X-Served-By")}
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, raw, err := conn.ReadMessage()
	if err != nil {
		return a, fmt.Errorf("read: %v", err)
	}
	var env envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return a, err
	}
	a.msg, a.payload = env.Type, env.Payload
	return a, nil
}

func register(base string) string {
	var b [6]byte
	rand.Read(b[:])
	body, _ := json.Marshal(map[string]string{"email": "lbcheck-" + hex.EncodeToString(b[:]) + "@example.com", "password": "correct horse battery", "displayName": "lbcheck"})
	var out struct {
		AccessToken string `json:"accessToken"`
	}
	post(base+"/auth/register", "", body, &out)
	if out.AccessToken == "" {
		fatalf("could not register (is authentication enabled on the target?)")
	}
	return out.AccessToken
}

func createDoc(base, token, title string) string {
	body, _ := json.Marshal(map[string]string{"title": title})
	var out struct {
		ID string `json:"id"`
	}
	post(base+"/docs", token, body, &out)
	if out.ID == "" {
		fatalf("could not create a document")
	}
	return out.ID
}

func post(u, token string, body []byte, out any) {
	req, _ := http.NewRequest("POST", u, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		fatalf("%s: %v", u, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		fatalf("%s: %d %s", u, resp.StatusCode, b)
	}
	json.Unmarshal(b, out)
}
