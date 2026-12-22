package main

import (
	"bufio"
	"bytes"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/html"
)

const (
	maxDepth       = 2
	maxRetries     = 2
	workerCount    = 4
	userAgentToken = "web-crawler"
	userAgent      = userAgentToken + "/0.1"
)

// config holds the two knobs from the command line: what to look for and
// how many pages we are allowed to fetch.
type config struct {
	find     string
	maxPages int
}

// crawler bundles the state shared across workers.
type crawler struct {
	cfg   config
	host  string
	rules *robotsRules

	mu        sync.Mutex // guards the fields below
	start     time.Time
	seen      map[string]bool
	fetched   int             // pages successfully fetched
	failed    int             // network errors, non-200 responses, read errors
	blocked   int             // URLs refused by robots.txt
	found     int             // occurrences of cfg.find across all fetched pages
	latencies []time.Duration // fetch latency for each successful page
}

// job is one unit of work for the pool: a normalized URL and its depth.
type job struct {
	url   string
	depth int
}

func main() {
	seed := flag.String("url", "https://maxalex.xyz", "URL to start crawling from")
	find := flag.String("find", "", "word or character to count on each crawled page")
	maxPages := flag.Int("max", 25, "maximum number of pages to fetch")
	flag.Parse()

	_, err := crawl(*seed, config{find: *find, maxPages: *maxPages})
	if err != nil {
		log.Fatal(err)
	}
}

// crawl runs a worker pool and returns the total number of occurrences of
// cfg.find.
func crawl(targetURL string, cfg config) (int, error) {
	seed, err := normalizeURL(targetURL)
	if err != nil {
		return 0, err
	}

	c := &crawler{
		cfg:   cfg,
		host:  seed.Host,
		rules: loadRobots(seed),
		seen:  make(map[string]bool),
	}
	c.start = time.Now()

	// The buffer can hold every job the budget allows, so a worker sending a
	// child job never blocks forever waiting for a receiver.
	capacity := cfg.maxPages
	if capacity < 1 {
		capacity = 1
	}
	jobs := make(chan job, capacity)

	// pending counts queued + in-flight jobs. When it hits zero, no worker is
	// running and no more jobs can be queued, so closing jobs is safe.
	var pending sync.WaitGroup
	c.enqueue(job{url: seed.String(), depth: 0}, jobs, &pending)

	go func() {
		pending.Wait()
		close(jobs)
	}()

	var workers sync.WaitGroup
	for i := 0; i < workerCount; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for j := range jobs {
				c.process(j, jobs, &pending)
			}
		}()
	}
	workers.Wait()
	c.printSummary()

	c.mu.Lock()
	defer c.mu.Unlock()
	return c.found, nil
}

// normalizeURL parses a URL and removes cosmetic differences so the same
// page always gets the same dedup key.
func normalizeURL(rawURL string) (*url.URL, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	u.Fragment = "" // #section points at the current page
	if u.Path == "" {
		u.Path = "/" // https://site and https://site/ are the same page
	}
	return u, nil
}

// enqueue adds a job if it is within the depth limit, unseen so far, and
// within the page budget. pending.Add happens while the current job is still
// pending, so the WaitGroup can never reach zero mid-enqueue.
func (c *crawler) enqueue(j job, jobs chan<- job, pending *sync.WaitGroup) {
	if j.depth > maxDepth {
		return
	}

	c.mu.Lock()
	if len(c.seen) >= c.cfg.maxPages || c.seen[j.url] {
		c.mu.Unlock()
		return
	}
	c.seen[j.url] = true
	pending.Add(1)
	c.mu.Unlock()

	jobs <- j
}

// process handles one job: fetch, count, extract links, queue children.
func (c *crawler) process(j job, jobs chan<- job, pending *sync.WaitGroup) {
	defer pending.Done()

	u, err := url.Parse(j.url)
	if err != nil {
		log.Printf("skip %q: %v", j.url, err)
		return
	}

	if !c.rules.allowed(u.Path) {
		c.mu.Lock()
		c.blocked++
		c.mu.Unlock()
		log.Printf("blocked by robots.txt: %s", j.url)
		return
	}
	c.rules.wait() // honor Crawl-delay before hitting the server

	fetchStart := time.Now()
	resp, err := fetch(j.url)
	latency := time.Since(fetchStart)
	if err != nil {
		c.mu.Lock()
		c.failed++
		c.mu.Unlock()
		log.Printf("skip %s: %v", j.url, err)
		return
	}

	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		c.mu.Lock()
		c.failed++
		c.mu.Unlock()
		log.Printf("skip %s: %s", j.url, resp.Status)
		return
	}

	// Read the body once so we can both count text and extract links from it.
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		c.mu.Lock()
		c.failed++
		c.mu.Unlock()
		log.Printf("skip %s: reading body: %v", j.url, err)
		return
	}

	count := countOccurrences(body, c.cfg.find)

	c.mu.Lock()
	c.fetched++
	c.found += count
	c.latencies = append(c.latencies, latency)
	c.mu.Unlock()

	links := extractLinks(bytes.NewReader(body), resp.Request.URL)
	if c.cfg.find != "" {
		fmt.Printf("%s (depth %d): %d links, %q x%d, latency %s\n", j.url, j.depth, len(links), c.cfg.find, count, latency.Round(time.Millisecond))
	} else {
		fmt.Printf("%s (depth %d): %d links, latency %s\n", j.url, j.depth, len(links), latency.Round(time.Millisecond))
	}

	for _, link := range links {
		linkURL, err := normalizeURL(link)
		if err != nil || linkURL.Host != c.host {
			continue // stay on the site we started on
		}
		c.enqueue(job{url: linkURL.String(), depth: j.depth + 1}, jobs, pending)
	}
}

// percentile returns the p-th percentile (1-100) from a sorted slice.
func percentile(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := (p*len(sorted)+99)/100 - 1 // ceiling of p% without floats
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// printSummary prints the crawl statistics accumulated across all workers.
func (c *crawler) printSummary() {
	c.mu.Lock()
	defer c.mu.Unlock()

	duration := time.Since(c.start)
	throughput := 0.0
	if duration > 0 {
		throughput = float64(c.fetched) / duration.Seconds()
	}

	fmt.Println("\n--- crawl statistics ---")
	fmt.Printf("duration:     %s\n", duration.Round(time.Millisecond))
	fmt.Printf("pages:        %d fetched, %d failed, %d blocked by robots.txt\n", c.fetched, c.failed, c.blocked)
	if attempted := c.fetched + c.failed + c.blocked; attempted > 0 {
		fmt.Printf("success rate: %.1f%%\n", 100*float64(c.fetched)/float64(attempted))
	}
	fmt.Printf("throughput:   %.2f pages/sec\n", throughput)

	if len(c.latencies) > 0 {
		sorted := append([]time.Duration(nil), c.latencies...)
		sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

		var total time.Duration
		for _, d := range sorted {
			total += d
		}
		avg := total / time.Duration(len(sorted))
		p95 := percentile(sorted, 95)

		fmt.Printf("latency:      avg %s, min %s, p95 %s, max %s\n",
			avg.Round(time.Millisecond),
			sorted[0].Round(time.Millisecond),
			p95.Round(time.Millisecond),
			sorted[len(sorted)-1].Round(time.Millisecond))
	}

	if c.cfg.find != "" {
		rate := 0.0
		if duration > 0 {
			rate = float64(c.found) / duration.Seconds()
		}
		fmt.Printf("found:        %q x%d (%.2f matches/sec)\n", c.cfg.find, c.found, rate)
	}
}

// fetch GETs a URL, retrying a few times on network errors or temporary
// server errors (5xx / 429). It gives up after maxRetries retries.
func fetch(pageURL string) (*http.Response, error) {
	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			// Small linear backoff: 500ms, 1000ms, ...
			time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
		}

		// Identify ourselves so site owners can see who is crawling and
		// robots.txt groups can target us by product token.
		req, err := http.NewRequest(http.MethodGet, pageURL, nil)
		if err != nil {
			return nil, err // malformed URL; retrying won't help
		}
		req.Header.Set("User-Agent", userAgent)

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			lastErr = err
			continue
		}

		// 404 and other 4xx (except 429) are final; retrying won't change them.
		if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests {
			resp.Body.Close()
			lastErr = fmt.Errorf("server returned %s", resp.Status)
			continue
		}
		return resp, nil
	}
	return nil, fmt.Errorf("giving up after %d attempts: %w", maxRetries+1, lastErr)
}

// robotsRule is one Allow or Disallow prefix from robots.txt.
type robotsRule struct {
	allow bool
	path  string
}

// robotsRules holds the rules for the current site plus rate-limit state.
type robotsRules struct {
	mu         sync.Mutex // guards lastFetch; held while waiting so workers take turns
	rules      []robotsRule
	crawlDelay time.Duration
	lastFetch  time.Time
}

// allowed reports whether path may be fetched, using longest-prefix matching
// with Allow winning ties. No matching rule means allowed.
func (r *robotsRules) allowed(path string) bool {
	if path == "" {
		path = "/"
	}
	bestLen := -1
	bestAllow := true
	for _, rule := range r.rules {
		if !strings.HasPrefix(path, rule.path) {
			continue
		}
		if len(rule.path) > bestLen || (len(rule.path) == bestLen && rule.allow) {
			bestLen = len(rule.path)
			bestAllow = rule.allow
		}
	}
	return bestAllow
}

// wait sleeps until crawlDelay has passed since the previous request. The
// lock is held during the sleep so concurrent workers space their requests
// rather than all sleeping at once and firing together.
func (r *robotsRules) wait() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.crawlDelay <= 0 {
		return
	}
	if elapsed := time.Since(r.lastFetch); elapsed < r.crawlDelay {
		time.Sleep(r.crawlDelay - elapsed)
	}
	r.lastFetch = time.Now()
}

// loadRobots fetches and parses <scheme>://<host>/robots.txt.
// If it is missing or unreadable we fall back to allowing everything.
func loadRobots(base *url.URL) *robotsRules {
	robotsURL := &url.URL{Scheme: base.Scheme, Host: base.Host, Path: "/robots.txt"}
	resp, err := fetch(robotsURL.String())
	if err != nil {
		log.Printf("robots.txt unavailable (%v); allowing all", err)
		return &robotsRules{}
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		log.Printf("robots.txt returned %s; allowing all", resp.Status)
		return &robotsRules{}
	}

	rules, err := parseRobots(resp.Body, userAgentToken)
	if err != nil {
		log.Printf("could not parse robots.txt (%v); allowing all", err)
		return &robotsRules{}
	}
	return rules
}

// parseRobots reads robots.txt text and returns the rules for bot.
func parseRobots(r io.Reader, bot string) (*robotsRules, error) {
	type group struct {
		agents []string
		rules  []robotsRule
		delay  time.Duration
	}

	var groups []group
	current := -1
	lastWasAgent := false

	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		line := scanner.Text()
		if i := strings.Index(line, "#"); i >= 0 {
			line = line[:i] // strip comments
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key = strings.ToLower(strings.TrimSpace(key))
		value = strings.TrimSpace(value)

		switch key {
		case "user-agent":
			// Consecutive User-agent lines share one group; a User-agent
			// after rules starts a new group.
			if current == -1 || !lastWasAgent {
				groups = append(groups, group{})
				current = len(groups) - 1
			}
			groups[current].agents = append(groups[current].agents, value)
			lastWasAgent = true

		case "allow", "disallow":
			if current == -1 {
				continue
			}
			lastWasAgent = false
			// "Disallow:" with no path means allow everything; ignore it.
			if value == "" {
				continue
			}
			groups[current].rules = append(groups[current].rules, robotsRule{
				allow: key == "allow",
				path:  value,
			})

		case "crawl-delay":
			if current == -1 {
				continue
			}
			lastWasAgent = false
			seconds, err := strconv.ParseFloat(value, 64)
			if err == nil && seconds > 0 {
				groups[current].delay = time.Duration(seconds * float64(time.Second))
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}

	// Prefer rules from groups that name our bot; fall back to "*".
	selectGroups := func(match func(group) bool) []group {
		var out []group
		for _, g := range groups {
			if match(g) {
				out = append(out, g)
			}
		}
		return out
	}

	matchesBot := func(g group) bool {
		for _, a := range g.agents {
			if strings.EqualFold(a, bot) {
				return true
			}
		}
		return false
	}
	matchesAll := func(g group) bool {
		for _, a := range g.agents {
			if a == "*" {
				return true
			}
		}
		return false
	}

	selected := selectGroups(matchesBot)
	if len(selected) == 0 {
		selected = selectGroups(matchesAll)
	}

	out := &robotsRules{}
	for _, g := range selected {
		out.rules = append(out.rules, g.rules...)
		if g.delay > out.crawlDelay {
			out.crawlDelay = g.delay
		}
	}
	return out, nil
}

// countOccurrences counts how many times term appears in the visible text
// of an HTML page. Matching is case-insensitive and non-overlapping.
func countOccurrences(body []byte, term string) int {
	if term == "" {
		return 0
	}
	needle := strings.ToLower(term)
	count := 0

	tokenizer := html.NewTokenizer(bytes.NewReader(body))
	for {
		tt := tokenizer.Next()
		if tt == html.ErrorToken {
			break
		}
		if tt == html.TextToken {
			text := strings.ToLower(string(tokenizer.Text()))
			count += strings.Count(text, needle)
		}
	}
	return count
}

func extractLinks(body io.Reader, baseURL *url.URL) []string {
	var links []string
	tokenizer := html.NewTokenizer(body)

	for {
		tt := tokenizer.Next()
		if tt == html.ErrorToken {
			break
		}
		if tt == html.StartTagToken {
			token := tokenizer.Token()
			if token.Data == "a" {
				for _, attr := range token.Attr {
					if attr.Key == "href" {
						parsed, err := baseURL.Parse(strings.TrimSpace(attr.Val))
						if err == nil && (parsed.Scheme == "http" || parsed.Scheme == "https") {
							links = append(links, parsed.String())
						}
					}
				}
			}
		}
	}
	return links
}
