package output

import (
	"context"
	"errors"
	"io"
	"os"
	"slices"
	"time"
)

// stream is a place that takes lines: a file or the standard output. A write
// that nobody reads cannot be interrupted, so it goes in a goroutine of its own,
// and there is one such goroutine for a place at most. The stream lives on when
// the relay does not wait any more: the next one who writes here waits for that
// write.
type stream struct {
	// path is the path of a file; without it out takes the lines.
	path string
	out  io.Writer

	// turn has a token while nobody writes. The fields below belong to the one
	// who has it.
	turn chan struct{}
	// torn tells that the last write has ended in the middle of a line.
	torn bool
	// written has, by the name of an output, the number of the last message of
	// it that is here. The relay of the output may not know that yet.
	written map[string]uint64
}

func newStream(path string, out io.Writer) *stream {
	s := &stream{path: path, out: out, turn: make(chan struct{}, 1), written: make(map[string]uint64)}
	s.turn <- struct{}{}
	return s
}

// lines writes messages to a stream, a line each.
type lines struct {
	output  string
	timeout time.Duration
	stream  *stream
}

var (
	errPreviousWrite = errors.New("the write before this one has not ended within the timeout")
	errWrite         = errors.New("the write has not ended within the timeout")
)

// send writes a pack at once. A write that ends after the timeout is not lost:
// the attempt after it finds its messages written.
func (l *lines) send(_ context.Context, messages []Message) (int, error) {
	s := l.stream
	limit := time.NewTimer(l.timeout)
	defer limit.Stop()
	select {
	case <-s.turn:
	case <-limit.C:
		return 0, errPreviousWrite
	}
	// A relay sends from the head of its queue on, so up to the last message
	// written everything is here.
	last := s.written[l.output]
	if n := countUpTo(messages, last); n > 0 {
		s.turn <- struct{}{}
		return n, nil
	}

	var text []byte
	for i := range messages {
		text = append(append(text, messages[i].Body...), '\n')
	}
	last = messages[len(messages)-1].Number
	done := make(chan error, 1)
	go func() {
		err := s.put(text)
		if err == nil {
			s.written[l.output] = last
		}
		s.turn <- struct{}{}
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			// A part of the pack may be there. It is not known which one, so all
			// of it goes again.
			return 0, err
		}
		return len(messages), nil
	case <-limit.C:
		return 0, errWrite
	}
}

func (l *lines) close() {}

// countUpTo returns how many of the messages have numbers up to last.
func countUpTo(messages []Message, last uint64) int {
	after := slices.IndexFunc(messages, func(m Message) bool { return m.Number > last })
	if after < 0 {
		return len(messages)
	}
	return after
}

// put writes whole lines. After a line that is torn it starts a new one, so that
// the torn one spoils nothing but itself.
func (s *stream) put(text []byte) error {
	place, torn, err := s.open()
	if err != nil {
		return err
	}
	if torn {
		text = append([]byte{'\n'}, text...)
	}
	n, err := place.Write(text)
	if n > 0 {
		s.torn = text[n-1] != '\n'
	}
	return errors.Join(err, place.Close())
}

// open returns where to write and whether the last line there is torn. A file
// is opened for every attempt: it may be moved away, and its directory may
// appear later.
func (s *stream) open() (place io.WriteCloser, torn bool, err error) {
	if s.path == "" {
		return neverClosed{s.out}, s.torn, nil
	}
	file, err := os.OpenFile(s.path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return nil, false, err
	}
	torn, err = s.endsTorn(file)
	if err != nil {
		return nil, false, errors.Join(err, file.Close())
	}
	return file, torn, nil
}

// endsTorn tells whether a file ends in the middle of a line, also one that a
// process before this one has left. A pipe or a device does not show its end.
func (s *stream) endsTorn(file *os.File) (bool, error) {
	info, err := file.Stat()
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return s.torn, nil
	}
	if info.Size() == 0 {
		return false, nil
	}
	// The file is open for writing only: a pipe that is open for reading too
	// would take the lines and lose them.
	written, err := os.Open(s.path)
	if err != nil {
		return false, err
	}
	defer func() { _ = written.Close() }()
	end := make([]byte, 1)
	if _, err := written.ReadAt(end, info.Size()-1); err != nil {
		return false, err
	}
	return end[0] != '\n', nil
}

// neverClosed is the standard output: it stays open to the end of the process.
type neverClosed struct {
	io.Writer
}

// Close does nothing.
func (neverClosed) Close() error { return nil }
