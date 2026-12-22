# Web Crawler 

This project is for mainly just an outlet for me to learn both Go and web crawling.

# What is web crawling?

Web crawling is the process of having an automated bot or "spider" that systemtically combs through the web to discover and catalog web pages in an attempt to find something specific. This specific thing may be something like data for price comparisons, monitoring changes or for gathering training data for LLMs. 

# How does it work?

Web crawling works by begining with an initial seed list. A seed list is just a set of known URLs and sitemaps to base our search on initially. 

We will next check the rules of each site we visit using their robot.txt file and meta tags to see what the page allows to be accessed or indexed.

Furthermore, we will then download the content of the pages we are visiting, read the text and data, and pull any links to pages that span from this page.

We will then add the newly discovered links into a queue to be visited later then prioritizing what site comes next in the queue and revisiting any sites we have not visited recently to index any changes that might have occured.

# What will my web crawler store and crawl?

My web crawler will crawl the popular western news sites and any independent sources like social media for any information on the stock market. 

# What statistics will I measure?

I will measure how fast the web crawler is able to index sites and how reliable the web crawler is. Specifically uptime, throughput and latency.

# How to run

```bash
go build -o web-crawler .
./web-crawler -url https://maxalex.xyz -find the -max 25
```

- `-url`: page to start crawling from
- `-find`: optional word or character to count in page text
- `-max`: maximum number of pages to try to crawl

The crawler sends a `web-crawler/0.1` User-Agent, checks `robots.txt` (including `Crawl-delay`), deduplicates URLs, stays on the starting host, and uses a 4-worker pool. At the end it prints duration, pages fetched/failed/blocked, throughput, latency (avg/min/p95/max), and match count.

# How I tested it

- `go vet ./...` and `go build` after each change.
- A temporary unit test for the robots.txt parser: bot-specific groups vs `*`, longest-prefix Allow/Disallow matching, and Crawl-delay parsing.
- Ran it against my own site (`https://maxalex.xyz`) and a 20-page run against `https://en.wikipedia.org` to confirm real-world robots blocking and latency.
- Ran `go run -race .` to check the worker pool for data races.
- 10k-page benchmark against a local Python server (seed page linking to 9,999 pages) with 4 workers, no search term:

```
duration:     470ms
pages:        10000 fetched, 0 failed, 0 blocked
success rate: 100.0%
throughput:   21298.18 pages/sec
latency:      avg <1ms, max 2ms
```

That benchmark measures the crawler's own overhead and scheduling on localhost; real sites are dominated by network latency and robots.txt rules (e.g. Wikipedia was ~100ms/page, ~13 pages/sec with 4 workers).

## Sandbox alternatives

If you don't want to hammer a live site while debugging:

- **Local fake site:** a small Python server that serves a seed page and thousands of linked pages — used for the 10k benchmark above (fast, deterministic, no network).
- **Kiwix offline Wikipedia:** `kiwix-serve` on a local ZIM dump gives zero-latency responses with realistic link density.
- **[books.toscrape.com](https://books.toscrape.com/):** purpose-built scraping sandbox (~1,000 books); a `-max 1000` run reached 586 pages within depth 2 at ~40 pages/sec, avg 95ms. Good warm-up before stress testing.

