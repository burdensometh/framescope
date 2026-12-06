// Command framescope-migrate performs the recoverable streaming v1→v2 event
// migration described in the observe package.
//
//	go run ./cmd/framescope-migrate \
//	    -source testdata/v1-events.jsonl \
//	    -output /tmp/v2-events.jsonl \
//	    -checkpoint /tmp/migration-checkpoint.json
//
// Re-running with the same -checkpoint resumes from the watermark; a completed
// checkpoint makes the run a no-op. Events already present in -output are
// suppressed by identity, so losing the checkpoint never produces a second
// final or duplicate lines. The final JSON summary (report + snapshot) is
// written to stderr; when -output is empty the v2 JSONL stream goes to stdout.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sync"

	"framescope/observe"
	"framescope/protocol"
)

// cliSink fans migrated events out to the v2 JSONL writer and an in-memory
// collector while deduplicating by event identity against the pre-seeded set
// (events already present in an existing output file).
type cliSink struct {
	writer  observe.Sink
	collect *observe.SliceSink
	seen    map[string]struct{}
	mu      sync.Mutex
}

func newCLISink(writer observe.Sink) *cliSink {
	return &cliSink{writer: writer, collect: observe.NewSliceSink(), seen: make(map[string]struct{})}
}

func (s *cliSink) seed(identities ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range identities {
		s.seen[id] = struct{}{}
	}
}

func (s *cliSink) AppendMigrated(event observe.Event) error {
	key := observe.EventIdentity(event)
	s.mu.Lock()
	_, dup := s.seen[key]
	if !dup {
		s.seen[key] = struct{}{}
	}
	s.mu.Unlock()

	// Always record for the run summary, even when the writer suppresses a
	// re-delivery.
	if err := s.collect.AppendMigrated(event); err != nil {
		return err
	}
	if dup {
		return observe.ErrAlreadyApplied
	}
	return s.writer.AppendMigrated(event)
}

func main() {
	source := flag.String("source", "testdata/v1-events.jsonl", "path to the v1 JSONL event log")
	output := flag.String("output", "", "path for the v2 JSONL output (empty writes v2 JSONL to stdout)")
	checkpoint := flag.String("checkpoint", "framescope-migration-checkpoint.json", "watermark file path (empty keeps the checkpoint in memory)")
	flag.Parse()

	if err := run(*source, *output, *checkpoint); err != nil {
		fmt.Fprintf(os.Stderr, "framescope-migrate: %v\n", err)
		os.Exit(1)
	}
}

func run(sourcePath, outputPath, checkpointPath string) error {
	src, err := os.Open(sourcePath)
	if err != nil {
		return fmt.Errorf("open source %q: %w", sourcePath, err)
	}
	defer src.Close()

	var writer observe.Sink = observe.NewJSONLSink(os.Stdout)
	if outputPath != "" {
		outFile, err := os.OpenFile(outputPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return fmt.Errorf("open output %q: %w", outputPath, err)
		}
		defer outFile.Close()
		writer = observe.NewJSONLSink(outFile)
	}

	sink := newCLISink(writer)

	// Seed identity dedup from an existing output so a crash between output
	// write and checkpoint save cannot duplicate a line on resume.
	if outputPath != "" {
		if existing, err := os.Open(outputPath); err == nil {
			events, decodeErr := observe.DecodeV2(existing)
			_ = existing.Close()
			if decodeErr != nil {
				return fmt.Errorf("scan existing output %q: %w", outputPath, decodeErr)
			}
			ids := make([]string, 0, len(events))
			for _, event := range events {
				ids = append(ids, observe.EventIdentity(event))
			}
			sink.seed(ids...)
		}
	}

	var store observe.CheckpointStore = observe.NewMemoryCheckpoint()
	if checkpointPath != "" {
		store = observe.NewFileCheckpoint(checkpointPath)
	}

	report, err := observe.NewMigrator(src, sink, store, observe.WithSourceName(sourcePath)).Run(context.Background())
	if err != nil {
		return err
	}

	// Build the summary snapshot from the full accumulated output when we
	// wrote a file (covers resumed/tail-only runs); otherwise use the events
	// collected in this process.
	var snapshot map[protocol.CallID]observe.CallSnapshot
	if outputPath != "" {
		if file, openErr := os.Open(outputPath); openErr == nil {
			events, decodeErr := observe.DecodeV2(file)
			_ = file.Close()
			if decodeErr != nil {
				return fmt.Errorf("decode migrated output for snapshot: %w", decodeErr)
			}
			snapshot = observe.BuildSnapshot(events)
		}
	}
	if snapshot == nil {
		snapshot = observe.BuildSnapshot(sink.collect.Events())
	}

	summary := struct {
		Report   *observe.Report                          `json:"report"`
		Snapshot map[protocol.CallID]observe.CallSnapshot `json:"snapshot"`
	}{Report: report, Snapshot: snapshot}

	enc := json.NewEncoder(os.Stderr)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	if err := enc.Encode(summary); err != nil {
		return fmt.Errorf("encode summary: %w", err)
	}
	return nil
}
