package webcrawler

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type FetchResult struct {
	body string
	urls []string
}

var crawlerDB = map[string]*FetchResult{
	"https://golang.org/": &FetchResult{
		"The Go Programming Language",
		[]string{
			"https://golang.org/pkg/",
			"https://golang.org/cmd/",
		},
	},
	"https://golang.org/pkg/": &FetchResult{
		"Packages",
		[]string{
			"https://golang.org/",
			"https://golang.org/cmd/",
			"https://golang.org/pkg/fmt/",
			"https://golang.org/pkg/os/",
		},
	},
	"https://golang.org/pkg/fmt/": &FetchResult{
		"Package fmt",
		[]string{
			"https://golang.org/",
			"https://golang.org/pkg/",
		},
	},
	"https://golang.org/pkg/os/": &FetchResult{
		"Package os",
		[]string{
			"https://golang.org/",
			"https://golang.org/pkg/",
		},
	},
}

func Fetcher(url string) <-chan *FetchResult {
	fmt.Println("inside fetcher")
	fetchResultStream := make(chan *FetchResult)

	fetch := func() {
		defer close(fetchResultStream)
		defer fmt.Println("done fetching: " + url)
		time.Sleep(1 * time.Millisecond)
		result := crawlerDB[url]
		fetchResultStream <- result
	}
	go fetch()

	return fetchResultStream
}

var ResultDB = make([]string, 0)

func Multiplexer(resultStream ...<-chan *FetchResult) (<-chan string, <-chan string) {
	fmt.Println("Inside multiplexer")
	bodyStream := make(chan string, len(resultStream))
	newUrlsStream := make(chan string, 1)
	multiplex := func() {
		defer close(bodyStream)
		defer close(newUrlsStream)
		for _, channel := range resultStream {
			fmt.Println("waiting on channel: ", channel)
			for result := range channel {
				if result == nil {
					continue
				}
				fmt.Println("got result: ", result.body)
				if len(result.urls) > 0 {
					fmt.Println("new urls: ", len(result.urls))
					for _, newUrl := range result.urls {
						newUrlsStream <- newUrl
					}

				}
				bodyStream <- result.body
				fmt.Println("sent result")
			}
		}
	}
	go multiplex()
	return newUrlsStream, bodyStream
}

func Persister(bodyStream <-chan string) {
	fmt.Println("Inside persister")
	var wg sync.WaitGroup
	var lock sync.Mutex
	for body := range bodyStream {
		persist := func(b string) {
			defer wg.Done()
			defer lock.Unlock()
			randomNumber := rand.Intn(10)
			time.Sleep(time.Duration(randomNumber * 1000))
			lock.Lock()
			ResultDB = append(ResultDB, b)
			fmt.Println("Persisted body: ", b)
		}
		wg.Add(1)
		go persist(body)
	}
	wg.Wait()
	defer fmt.Println("Done persisting")
}
