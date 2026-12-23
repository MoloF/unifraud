package store

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
)

// sealedLogs flushes the logs Badger has stopped writing to. The Sync of
// Badger flushes the log of the memtable and the value log it writes to now.
// When one of them fills up, Badger starts another and does not flush the
// full one: a batch written just before would be lost in a power failure,
// while the batches after it would stay.
type sealedLogs struct {
	directory string

	mu sync.Mutex
	// seen holds the logs of the last call; true is a full log that is on
	// the disk already.
	seen map[string]bool
}

// logSuffixes are the logs of the memtables and of the values. Their names
// are numbers that only grow.
var logSuffixes = []string{".mem", ".vlog"}

// sync flushes the logs that became full since the last call. It is called
// after the Sync of Badger, so a log that fills up in between is flushed by
// one of the two.
func (s *sealedLogs) sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	files, err := os.ReadDir(s.directory)
	if err != nil {
		return fmt.Errorf("list the logs: %w", err)
	}
	seen := make(map[string]bool)
	newNames := false
	for _, suffix := range logSuffixes {
		current := lastLog(files, suffix)
		for _, file := range files {
			name := file.Name()
			if filepath.Ext(name) != suffix {
				continue
			}
			flushed, known := s.seen[name]
			newNames = newNames || !known
			if name != current && !flushed {
				if err := flushFile(filepath.Join(s.directory, name)); err != nil {
					return err
				}
				flushed = true
			}
			seen[name] = flushed
		}
	}
	if newNames {
		// The name of a new file is on the disk only when its directory is.
		if err := flushFile(s.directory); err != nil {
			return err
		}
	}
	s.seen = seen
	return nil
}

// lastLog returns the log with the largest number: the one in use. The names
// have leading zeros, so of two names the longer one has the larger number.
func lastLog(files []fs.DirEntry, suffix string) string {
	last := ""
	for _, file := range files {
		name := file.Name()
		if filepath.Ext(name) != suffix {
			continue
		}
		if len(name) > len(last) || len(name) == len(last) && name > last {
			last = name
		}
	}
	return last
}

// flushFile flushes a file or a directory. The pages Badger has written
// through its mapping of the file are the pages of the file, so any
// descriptor flushes them. A file that is gone needs no flush: Badger deletes
// a full log after its data is on the disk in another file.
func flushFile(name string) error {
	file, err := os.Open(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("flush a log: %w", err)
	}
	return errors.Join(file.Sync(), file.Close())
}
