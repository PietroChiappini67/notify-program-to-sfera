package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type StreamCheckpoint struct {
	ConfirmedResumeTokenHex string    `json:"confirmedResumeTokenHex,omitempty"`
	LastConfirmedID         string    `json:"lastConfirmedId,omitempty"`
	StartOperationTimeT     uint32    `json:"startOperationTimeT,omitempty"`
	StartOperationTimeI     uint32    `json:"startOperationTimeI,omitempty"`
	UpdatedAt               time.Time `json:"updatedAt"`
}

type StateStore struct {
	path string
}

func newStateStore(path string) *StateStore {
	return &StateStore{path: path}
}

func (s *StateStore) Load() (StreamCheckpoint, bool, error) {
	if s.path == "" {
		return StreamCheckpoint{}, false, nil
	}
	data, err := os.ReadFile(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return StreamCheckpoint{}, false, nil
		}
		return StreamCheckpoint{}, false, fmt.Errorf("lettura file resume token %s: %w", s.path, err)
	}
	var cp StreamCheckpoint
	if err := json.Unmarshal(data, &cp); err != nil {
		return StreamCheckpoint{}, false, fmt.Errorf("decodifica file resume token %s: %w", s.path, err)
	}
	if cp.ConfirmedResumeTokenHex != "" {
		rawBytes, err := hex.DecodeString(cp.ConfirmedResumeTokenHex)
		if err != nil || len(rawBytes) == 0 {
			return StreamCheckpoint{}, false, fmt.Errorf("resume token corrotto in %s", s.path)
		}
		if err := bson.Raw(rawBytes).Validate(); err != nil {
			return StreamCheckpoint{}, false, fmt.Errorf("resume token BSON non valido in %s: %w", s.path, err)
		}
	}
	return cp, true, nil
}

func (cp StreamCheckpoint) ConfirmedResumeToken() bson.Raw {
	if cp.ConfirmedResumeTokenHex == "" {
		return nil
	}
	b, err := hex.DecodeString(cp.ConfirmedResumeTokenHex)
	if err != nil {
		return nil
	}
	return bson.Raw(b)
}

func (cp StreamCheckpoint) StartOperationTime() *bson.Timestamp {
	if cp.StartOperationTimeT == 0 && cp.StartOperationTimeI == 0 {
		return nil
	}
	return &bson.Timestamp{T: cp.StartOperationTimeT, I: cp.StartOperationTimeI}
}

// SaveInitialStartTime registra l'operationTime iniziale al primo avvio assoluto,
// prima che qualunque evento sia stato confermato, cosi eventuali insert avvenuti
// durante un disservizio del broker non vanno persi nemmeno in caso di riavvio del servizio.
func (s *StateStore) SaveInitialStartTime(ts bson.Timestamp) error {
	if s.path == "" {
		return nil
	}
	cp := StreamCheckpoint{
		StartOperationTimeT: ts.T,
		StartOperationTimeI: ts.I,
		UpdatedAt:           time.Now().UTC(),
	}
	return s.writeAtomic(cp)
}

// SaveConfirmed persiste il resumeToken esclusivamente dopo la conferma positiva del broker RabbitMQ.
func (s *StateStore) SaveConfirmed(token bson.Raw, docID string) error {
	if s.path == "" || len(token) == 0 {
		return nil
	}
	cp := StreamCheckpoint{
		ConfirmedResumeTokenHex: hex.EncodeToString(token),
		LastConfirmedID:         docID,
		UpdatedAt:               time.Now().UTC(),
	}
	return s.writeAtomic(cp)
}

func (s *StateStore) writeAtomic(cp StreamCheckpoint) error {
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("creazione directory stato %s: %w", dir, err)
	}
	payload, err := json.MarshalIndent(cp, "", "  ")
	if err != nil {
		return fmt.Errorf("serializzazione checkpoint: %w", err)
	}
	tmpPath := s.path + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return fmt.Errorf("apertura file temporaneo %s: %w", tmpPath, err)
	}
	if _, err := f.Write(payload); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("scrittura file temporaneo %s: %w", tmpPath, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("sync file temporaneo %s: %w", tmpPath, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("chiusura file temporaneo %s: %w", tmpPath, err)
	}

	var renameErr error
	for attempt := 0; attempt < 4; attempt++ {
		if renameErr = os.Rename(tmpPath, s.path); renameErr == nil {
			return nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	_ = os.Remove(tmpPath)
	return fmt.Errorf("aggiornamento atomico %s: %w", s.path, renameErr)
}
