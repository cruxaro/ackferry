package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/orivstelq/ackferry"
)

type stagedOutput struct {
	path      string
	dir       *os.Root
	dirInfo   os.FileInfo
	published bool
	commitErr error
	files     []*os.File
	touched   []string
}

func (s *stagedOutput) sinks(n int) ([]io.Writer, func([]ackferry.StreamStats) error, error) {
	if err := os.Mkdir(s.path, 0700); err != nil {
		return nil, nil, err
	}
	dir, err := os.OpenRoot(s.path)
	if err != nil {
		return nil, nil, err
	}
	s.dir = dir
	info, err := s.dir.Stat(".")
	if err != nil {
		return nil, nil, err
	}
	s.dirInfo = info
	writers := make([]io.Writer, n)
	for i := range writers {
		part := fmt.Sprintf("stream-%02d.part", i+1)
		file, err := s.dir.OpenFile(part, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return nil, nil, err
		}
		s.files = append(s.files, file)
		s.touched = append(s.touched, part)
		writers[i] = file
	}
	return writers, s.publish, nil
}

func (s *stagedOutput) publish(streams []ackferry.StreamStats) error {
	current, err := os.Lstat(s.path)
	if err != nil || !os.SameFile(current, s.dirInfo) {
		return errors.Join(errors.New("output directory changed during the transfer"), err)
	}
	type entry struct {
		File string `json:"file"`
		ackferry.StreamStats
	}
	entries := make([]entry, len(streams))
	for i, file := range s.files {
		if err := errors.Join(file.Sync(), file.Close()); err != nil {
			s.files[i] = nil
			return err
		}
		s.files[i] = nil
		base := fmt.Sprintf("stream-%02d.bin", i+1)
		part := fmt.Sprintf("stream-%02d.part", i+1)
		// Link fails if final exists. Peers never choose output paths.
		if err := s.dir.Link(part, base); err != nil {
			return err
		}
		s.touched = append(s.touched, base)
		if err := s.dir.Remove(part); err != nil {
			return err
		}
		entries[i] = entry{File: base, StreamStats: streams[i]}
	}
	const part = "manifest.part"
	file, err := s.dir.OpenFile(part, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	s.touched = append(s.touched, part)
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err := errors.Join(encoder.Encode(entries), file.Sync(), file.Close()); err != nil {
		return err
	}
	if err := s.dir.Link(part, "manifest.json"); err != nil {
		return err
	}
	s.published = true
	if err := s.dir.Remove(part); err != nil {
		s.commitErr = fmt.Errorf("output published, remove manifest staging: %w", err)
	}
	return nil
}

func (s *stagedOutput) cleanup() error {
	if s.dir == nil {
		return nil
	}
	if s.published {
		return errors.Join(s.commitErr, s.dir.Close())
	}
	var err error
	for _, file := range s.files {
		if file != nil {
			err = errors.Join(err, file.Close())
		}
	}
	for _, filename := range s.touched {
		if removeErr := s.dir.Remove(filename); !errors.Is(removeErr, os.ErrNotExist) {
			err = errors.Join(err, removeErr)
		}
	}
	err = errors.Join(err, s.dir.Close())
	current, statErr := os.Lstat(s.path)
	if statErr == nil && s.dirInfo != nil && os.SameFile(current, s.dirInfo) {
		return errors.Join(err, os.Remove(s.path))
	}
	return err
}
