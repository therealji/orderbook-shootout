package main

import (
	"fmt"
	"os"
	"time"

	"github.com/therealji/orderbook-shootout/order-matching-engine-go/internal/matchingengine"
)

func main() {
	engine := matchingengine.NewExchange(0)
	server := matchingengine.NewTcpServer(engine, 8080)
	fmt.Println("Starting Order Matching Engine Server...")
	if err := server.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to start server: %v\n", err)
		os.Exit(1)
	}
	for {
		time.Sleep(time.Second)
	}
}
