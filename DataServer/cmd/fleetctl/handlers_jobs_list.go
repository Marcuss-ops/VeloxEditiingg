package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

func runJobList(client *fleetClient, args []string) int {
	fs := flag.NewFlagSet("job list", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	status := fs.String("status", "", "comma-separated job statuses")
	limit := fs.Int("limit", 50, "page size (1..100)")
	offset := fs.Int("offset", 0, "zero-based page offset")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 || *limit < 1 || *limit > 100 || *offset < 0 {
		fmt.Fprintln(os.Stderr, fmtExit(ExitMisuse, "usage: fleetctl job list [--status STATUS[,STATUS]] [--limit 1..100] [--offset N]"))
		return ExitMisuse
	}
	query := url.Values{}
	if strings.TrimSpace(*status) != "" {
		query.Set("status", strings.ToUpper(strings.TrimSpace(*status)))
	}
	query.Set("limit", strconv.Itoa(*limit))
	query.Set("offset", strconv.Itoa(*offset))
	path := "/api/v1/admin/jobs?" + query.Encode()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var response map[string]any
	statusCode, err := client.doJSON(ctx, "GET", path, nil, &response)
	if err != nil {
		fmt.Fprintln(os.Stderr, fmtExit(ExitUnexpected, "%v", err))
		return ExitUnexpected
	}
	if statusCode < 200 || statusCode >= 300 {
		ec := MapHTTPStatusToOpExit(statusCode)
		fmt.Fprintln(os.Stderr, fmtExit(ec, "GET %s status=%d", path, statusCode))
		return ec
	}
	if err := json.NewEncoder(os.Stdout).Encode(response); err != nil {
		fmt.Fprintln(os.Stderr, fmtExit(ExitUnexpected, "encode job list: %v", err))
		return ExitUnexpected
	}
	return ExitOK
}
