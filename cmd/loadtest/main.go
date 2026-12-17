package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	apiURL := flag.String("api", "http://localhost:8080", "API base URL")
	adminKey := flag.String("admin-key", "wh_admin_dev_key", "Admin API key")
	receiverURL := flag.String("receiver", "http://mock-receiver:9095/webhook/ok", "Target webhook URL reachable by workers")
	customersN := flag.Int("customers", 10, "Number of concurrent customers/endpoints")
	totalEvents := flag.Int("events", 500, "Total events to send")
	concurrency := flag.Int("concurrency", 25, "Concurrent HTTP sender goroutines")
	waitTimeout := flag.Duration("wait", 60*time.Second, "Max time to wait for all deliveries to succeed")
	flag.Parse()

	client := &http.Client{Timeout: 10 * time.Second}

	type tenant struct {
		id     string
		apiKey string
		epID   string
	}
	tenants := make([]tenant, 0, *customersN)
	for i := 0; i < *customersN; i++ {
		custResp := mustPostJSON(client, *apiURL+"/v1/customers", map[string]any{
			"name": fmt.Sprintf("loadtest-customer-%d", i+1),
		}, map[string]string{"X-Admin-Key": *adminKey})
		cust := custResp["customer"].(map[string]any)
		apiKey := custResp["api_key"].(string)
		custID := cust["id"].(string)

		epResp := mustPostJSON(client, *apiURL+"/v1/endpoints", map[string]any{
			"url":         *receiverURL,
			"description": fmt.Sprintf("loadtest endpoint %d", i+1),
			"max_retries": 3,
			"timeout_ms":  5000,
		}, map[string]string{"X-API-Key": apiKey})
		ep := epResp["endpoint"].(map[string]any)
		tenants = append(tenants, tenant{
			id:     custID,
			apiKey: apiKey,
			epID:   ep["id"].(string),
		})
	}

	fmt.Printf("Setup complete: %d customers/endpoints created. Sending %d events with concurrency=%d...\n",
		*customersN, *totalEvents, *concurrency)

	beforeStats := getStats(client, *apiURL)
	baseSucceeded := int64(beforeStats["succeeded_deliveries"].(float64))

	var idx atomic.Int64
	var ingested atomic.Int64
	var failedIngest atomic.Int64
	var mu sync.Mutex
	ingestLatencies := make([]float64, 0, *totalEvents)

	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < *concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				n := int(idx.Add(1)) - 1
				if n >= *totalEvents {
					return
				}
				t := tenants[n%len(tenants)]
				body, _ := json.Marshal(map[string]any{
					"event_type": "order.created",
					"payload": map[string]any{
						"order_id": n + 1,
						"customer": t.id,
						"amount":   42.50,
					},
				})
				req, _ := http.NewRequest(http.MethodPost, *apiURL+"/v1/events", bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-API-Key", t.apiKey)

				t0 := time.Now()
				resp, err := client.Do(req)
				latMS := float64(time.Since(t0).Microseconds()) / 1000.0
				if err != nil {
					failedIngest.Add(1)
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode >= 200 && resp.StatusCode < 300 {
					ingested.Add(1)
					mu.Lock()
					ingestLatencies = append(ingestLatencies, latMS)
					mu.Unlock()
				} else {
					failedIngest.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	ingestElapsed := time.Since(start)

	fmt.Printf("Ingestion complete: %d/%d succeeded (%d failed) in %.2fs (%.1f events/sec)\n",
		ingested.Load(), *totalEvents, failedIngest.Load(), ingestElapsed.Seconds(),
		float64(ingested.Load())/ingestElapsed.Seconds())

	// Wait for workers to drain all newly ingested deliveries.
	targetSucceeded := baseSucceeded + ingested.Load()
	deadline := time.Now().Add(*waitTimeout)
	var finalStats map[string]any
	for time.Now().Before(deadline) {
		finalStats = getStats(client, *apiURL)
		curSucceeded := int64(finalStats["succeeded_deliveries"].(float64))
		if curSucceeded >= targetSucceeded {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	totalElapsed := time.Since(start)
	if finalStats == nil {
		finalStats = getStats(client, *apiURL)
	}
	deliveredDelta := int64(finalStats["succeeded_deliveries"].(float64)) - baseSucceeded

	sort.Float64s(ingestLatencies)
	fmt.Println("\n=== Load Test Results ===")
	fmt.Printf("Customers / Endpoints : %d\n", *customersN)
	fmt.Printf("Events Ingested       : %d\n", ingested.Load())
	fmt.Printf("Deliveries Succeeded  : %d\n", deliveredDelta)
	fmt.Printf("Total Drain Time      : %.2fs\n", totalElapsed.Seconds())
	fmt.Printf("Ingest Throughput     : %.1f events/sec\n", float64(ingested.Load())/ingestElapsed.Seconds())
	fmt.Printf("End-to-End Throughput : %.1f deliveries/sec\n", float64(deliveredDelta)/totalElapsed.Seconds())
	fmt.Printf("Ingest Latency (ms)   : p50=%.2f  p95=%.2f  p99=%.2f\n",
		percentile(ingestLatencies, 0.50), percentile(ingestLatencies, 0.95), percentile(ingestLatencies, 0.99))
	fmt.Printf("Delivery Latency (ms) : avg=%.2f  p50=%.2f  p95=%.2f  p99=%.2f\n",
		finalStats["avg_latency_ms"], finalStats["p50_latency_ms"], finalStats["p95_latency_ms"], finalStats["p99_latency_ms"])

	if deliveredDelta < ingested.Load() {
		fmt.Fprintf(os.Stderr, "WARNING: only %d/%d deliveries completed before timeout\n", deliveredDelta, ingested.Load())
		os.Exit(1)
	}
}

func mustPostJSON(client *http.Client, url string, body any, headers map[string]string) map[string]any {
	b, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		fmt.Fprintf(os.Stderr, "POST %s error: %v\n", url, err)
		os.Exit(1)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		fmt.Fprintf(os.Stderr, "POST %s HTTP %d: %s\n", url, resp.StatusCode, string(raw))
		os.Exit(1)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		fmt.Fprintf(os.Stderr, "decode %s error: %v\n", url, err)
		os.Exit(1)
	}
	return out
}

func getStats(client *http.Client, apiURL string) map[string]any {
	resp, err := client.Get(apiURL + "/v1/dashboard/stats")
	if err != nil {
		fmt.Fprintf(os.Stderr, "GET stats error: %v\n", err)
		os.Exit(1)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return out
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}
