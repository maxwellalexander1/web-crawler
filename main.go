package main

import (
	"fmt"
	"net/http"
	"strings"
	"net/url"
	"io"
	"log"
	"golang.org/x/net/html"
)


func main() {
	err := crawl("https://maxalex.xyz")
	if err != nil {
		log.Fatal(err)
	}
}

func crawl(targetURL string) error {
	resp, err := http.Get(targetURL)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	links := extractLinks(resp.Body, resp.Request.URL)

	// This loop prints every link found on the page
	for _, link := range links {
		fmt.Println(link)
	}
	return nil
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
