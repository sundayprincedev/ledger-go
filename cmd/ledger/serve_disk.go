package main

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"

	"github.com/sundayprincedev/ledger/internal/data"
	apperrors "github.com/sundayprincedev/ledger/internal/errors"
)

const frameHeaderSize = 20

func (s *server) prepareDataDir() error {
	if err := os.MkdirAll(s.cfg.dataDir, 0o755); err != nil {
		return &apperrors.ServeError{Step: apperrors.ServeStepDataDir, Path: s.cfg.dataDir, Err: err}
	}
	if _, err := os.Stat(s.seedPath()); err == nil {
		return nil
	}
	raw, err := os.ReadFile(s.cfg.seedSource)
	if err != nil {
		return &apperrors.ServeError{Step: apperrors.ServeStepCopySeed, Path: s.cfg.seedSource, Err: err}
	}
	if err := os.WriteFile(s.seedPath(), raw, 0o644); err != nil {
		return &apperrors.ServeError{Step: apperrors.ServeStepCopySeed, Path: s.seedPath(), Err: err}
	}
	return nil
}

func writeSeed(path string, seed data.SeedData) error {
	raw, err := json.MarshalIndent(seed, "", "  ")
	if err != nil {
		return &apperrors.ServeError{Step: apperrors.ServeStepWriteSeed, Path: path, Err: err}
	}
	tmp := filepath.Join(filepath.Dir(path), ".seed.json.tmp")
	if err := os.WriteFile(tmp, append(raw, '\n'), 0o644); err != nil {
		return &apperrors.ServeError{Step: apperrors.ServeStepWriteSeed, Path: tmp, Err: err}
	}
	if err := os.Rename(tmp, path); err != nil {
		return &apperrors.ServeError{Step: apperrors.ServeStepWriteSeed, Path: path, Err: err}
	}
	return nil
}

type scannedRecord struct {
	Index   int    `json:"index"`
	Offset  int64  `json:"offset"`
	Size    int    `json:"size"`
	Payload string `json:"payload"`
	Torn    bool   `json:"torn,omitempty"`
	Corrupt bool   `json:"corrupt,omitempty"`
}

func scanJournal(path string) ([]scannedRecord, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return []scannedRecord{}, nil
	}
	if err != nil {
		return nil, err
	}

	records := []scannedRecord{}
	offset := 0
	for offset < len(raw) {
		rest := raw[offset:]
		record := scannedRecord{Index: len(records), Offset: int64(offset)}

		if len(rest) < frameHeaderSize {
			record.Size = len(rest)
			record.Torn = true
			records = append(records, record)
			break
		}

		if crc32.ChecksumIEEE(rest[0:12]) != binary.BigEndian.Uint32(rest[12:16]) {
			record.Size = len(rest)
			record.Corrupt = true
			record.Payload = string(rest[frameHeaderSize:])
			records = append(records, record)
			break
		}

		end := frameHeaderSize + int(binary.BigEndian.Uint32(rest[0:4]))
		if end > len(rest) {
			record.Size = len(rest)
			record.Torn = true
			record.Payload = string(rest[frameHeaderSize:])
			records = append(records, record)
			break
		}

		payload := rest[frameHeaderSize:end]
		record.Size = end
		record.Payload = string(payload)
		record.Corrupt = crc32.ChecksumIEEE(payload) != binary.BigEndian.Uint32(rest[16:20])
		records = append(records, record)
		offset += end
	}
	return records, nil
}

func (s *server) noteTornTail() {
	records, err := scanJournal(s.journalPath())
	if err != nil || len(records) == 0 {
		return
	}
	last := records[len(records)-1]
	if last.Torn {
		s.out.Printf("disk     ledger.log ends with %d bytes of an unfinished record (record %d); recovery will cut them off", last.Size, last.Index+1)
	}
}

func (s *server) damage() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.damaged != nil {
		return apperrors.ErrAlreadyDamaged
	}

	records, err := scanJournal(s.journalPath())
	if err != nil {
		return &apperrors.ServeError{Step: apperrors.ServeStepDamage, Path: s.journalPath(), Err: err}
	}
	var candidates []scannedRecord
	for i, record := range records {
		if i < len(records)-1 && !record.Torn && !record.Corrupt {
			candidates = append(candidates, record)
		}
	}
	if len(candidates) == 0 {
		return apperrors.ErrNothingToDamage
	}

	target := candidates[len(candidates)/2]
	position := target.Offset + frameHeaderSize + int64(len(target.Payload)/2)

	original, err := flipByte(s.journalPath(), position)
	if err != nil {
		return &apperrors.ServeError{Step: apperrors.ServeStepDamage, Path: s.journalPath(), Err: err}
	}
	s.damaged = &damage{record: target.Index, offset: position, original: original}
	s.out.Printf("disk     flipped one byte in record %d at offset %d: its checksum no longer matches. Nothing notices until the journal is read again", target.Index+1, position)
	return nil
}

func (s *server) restore() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.damaged == nil {
		return apperrors.ErrNothingToRestore
	}

	f, err := os.OpenFile(s.journalPath(), os.O_RDWR, 0o644)
	if err != nil {
		return &apperrors.ServeError{Step: apperrors.ServeStepRestore, Path: s.journalPath(), Err: err}
	}
	defer f.Close()
	if _, err := f.WriteAt([]byte{s.damaged.original}, s.damaged.offset); err != nil {
		return &apperrors.ServeError{Step: apperrors.ServeStepRestore, Path: s.journalPath(), Err: err}
	}
	if err := f.Sync(); err != nil {
		return &apperrors.ServeError{Step: apperrors.ServeStepRestore, Path: s.journalPath(), Err: err}
	}
	s.out.Printf("disk     record %d restored from backup", s.damaged.record+1)
	s.damaged = nil
	return nil
}

func flipByte(path string, position int64) (byte, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	buf := make([]byte, 1)
	if _, err := f.ReadAt(buf, position); err != nil {
		return 0, err
	}
	original := buf[0]
	buf[0] ^= 0x20
	if _, err := f.WriteAt(buf, position); err != nil {
		return 0, err
	}
	return original, f.Sync()
}
