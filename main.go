package main

import (
	"fmt"
	"os"
	"web-crawler/webcrawler"
)

var depth = 5

func main() {
	seedUrl := os.Args[1]
	input := make([]string, 0)
	input = append(input, seedUrl)
	visited := make(map[string]bool)

	fmt.Println(seedUrl)
	for depth >= 0 && len(input) > 0 {

		channels := make([]<-chan *webcrawler.FetchResult, 0)
		for _, url := range input {
			visited[url] = true
			fetcherStream := webcrawler.Fetcher(url)
			channels = append(channels, fetcherStream)
		}
		newUrlStream, persistChannel := webcrawler.Multiplexer(channels...)
		input = make([]string, 0)
		deduper := func() {
			fmt.Println("waiting for new urls in main")
			for s := range newUrlStream {
				if ok, _ := visited[s]; !ok {
					input = append(input, s)
				}
			}
		}
		go deduper()
		webcrawler.Persister(persistChannel)
		depth--
	}

	fmt.Println("----------- Crawling result is here --------------")
	for _, body := range webcrawler.ResultDB {
		fmt.Println(body)
	}
}
