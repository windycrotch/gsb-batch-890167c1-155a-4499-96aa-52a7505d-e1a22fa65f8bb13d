// Package store implements a sharded concurrent in-memory key-value store.
//
// RDB binary format:
//   - Magic bytes: "KACHE" (5 bytes)
//   - Version byte: 1 (1 byte)
//   - Repeating entries until EOF:
//     key length    (uint32 BE)
//     key bytes
//     type byte     (0=string, 1=int64, 2=hash, 3=list)
//     value length  (uint32 BE)
//     value bytes
//     has_expiry    (1 byte: 0 or 1)
//     [expiry ns    (int64 BE) only if has_expiry == 1]
package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"
)

const rdbMagic = "KACHE"
const rdbVersion = 1

// rdbEntry is an internal helper used during RDB serialization.
type rdbEntry struct {
	entry *Entry
	key   string
}

// SaveRDB writes the current store state to an RDB file using a custom binary
// format (see package docs). It iterates over shards progressively, acquiring
// a read lock on one shard at a time to avoid blocking writers across the
// entire store. Expired entries are skipped.
//
// The snapshot is written to a temporary file, fsynced to disk and then
// atomically renamed into place, so a crash or kill can never leave a
// half-written RDB at the target path.
func (s *Store) SaveRDB(filename string) error {
	tmp := filename + ".tmp"
	file, err := os.Create(tmp)
	if err != nil {
		return fmt.Errorf("failed to create RDB file: %w", err)
	}

	// Write header: magic bytes + version byte
	if _, err := file.Write([]byte(rdbMagic)); err != nil {
		return fmt.Errorf("failed to write RDB header: %w", err)
	}
	if _, err := file.Write([]byte{rdbVersion}); err != nil {
		return fmt.Errorf("failed to write RDB version: %w", err)
	}

	// Progressive shard-by-shard snapshot
	var allEntries []rdbEntry
	for i := 0; i < NumShards; i++ {
		shard := s.shards[i]
		shard.mu.RLock()
		entries := make([]rdbEntry, 0, len(shard.data))
		now := time.Now()
		for key, entry := range shard.data {
			if entry.ExpiresAt != nil && now.After(*entry.ExpiresAt) {
				continue
			}
			entries = append(entries, rdbEntry{key: key, entry: entry})
		}
		shard.mu.RUnlock()
		allEntries = append(allEntries, entries...)
	}

	// Encode all entries
	for _, e := range allEntries {
		if err := writeEntry(file, e.key, e.entry); err != nil {
			file.Close()
			os.Remove(tmp)
			return fmt.Errorf("failed to write RDB entry: %w", err)
		}
	}

	// Flush and fsync before the rename so the on-disk snapshot is complete
	// and durable the instant it becomes visible.
	if err := file.Sync(); err != nil {
		file.Close()
		os.Remove(tmp)
		return fmt.Errorf("failed to fsync RDB file: %w", err)
	}
	if err := file.Close(); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("failed to close RDB file: %w", err)
	}

	if err := os.Rename(tmp, filename); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("failed to finalize RDB file: %w", err)
	}

	slog.Info("rdb snapshot saved", "keys", len(allEntries), "path", filename, "component", "rdb")
	return nil
}

func writeEntry(file *os.File, key string, entry *Entry) error {
	// Write key
	if err := binary.Write(file, binary.BigEndian, uint32(len(key))); err != nil {
		return err
	}
	if _, err := file.WriteString(key); err != nil {
		return err
	}

	// Determine type and serialize value
	var typeByte byte
	var valueBytes []byte
	var err error

	switch v := entry.Value.(type) {
	case string:
		typeByte = 0
		valueBytes = []byte(v)
	case int64:
		typeByte = 1
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, uint64(v))
		valueBytes = buf
	case *Hash:
		typeByte = 2
		valueBytes, err = serializeHash(v)
		if err != nil {
			return err
		}
	case *List:
		typeByte = 3
		elems := v.GetElements()
		buf := new(bytes.Buffer)
		if err := binary.Write(buf, binary.BigEndian, uint32(len(elems))); err != nil {
			return err
		}
		for _, e := range elems {
			eBytes := []byte(e)
			if err := binary.Write(buf, binary.BigEndian, uint32(len(eBytes))); err != nil {
				return err
			}
			buf.Write(eBytes)
		}
		valueBytes = buf.Bytes()
	default:
		// Skip unknown types
		return nil
	}

	// Write type byte
	if _, err := file.Write([]byte{typeByte}); err != nil {
		return err
	}

	// Write value
	if err := binary.Write(file, binary.BigEndian, uint32(len(valueBytes))); err != nil {
		return err
	}
	if _, err := file.Write(valueBytes); err != nil {
		return err
	}

	// Write expiry
	if entry.ExpiresAt != nil {
		if _, err := file.Write([]byte{1}); err != nil {
			return err
		}
		if err := binary.Write(file, binary.BigEndian, entry.ExpiresAt.UnixNano()); err != nil {
			return err
		}
	} else {
		if _, err := file.Write([]byte{0}); err != nil {
			return err
		}
	}

	return nil
}

func serializeHash(h *Hash) ([]byte, error) {
	fields := h.GetFields()
	buf := new(bytes.Buffer)
	if err := binary.Write(buf, binary.BigEndian, uint32(len(fields))); err != nil {
		return nil, err
	}
	for k, v := range fields {
		if err := binary.Write(buf, binary.BigEndian, uint32(len(k))); err != nil {
			return nil, err
		}
		if _, err := buf.WriteString(k); err != nil {
			return nil, err
		}
		if err := binary.Write(buf, binary.BigEndian, uint32(len(v))); err != nil {
			return nil, err
		}
		if _, err := buf.WriteString(v); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

// LoadRDB loads the store state from an RDB file, validating the magic
// header and version byte. It clears all existing data before loading and
// skips any entries that have already expired. Each entry is inserted into
// its target shard under the shard's write lock.
func (s *Store) LoadRDB(filename string) error {
	file, err := os.Open(filename)
	if err != nil {
		return fmt.Errorf("failed to open RDB file: %w", err)
	}
	defer file.Close()

	// Read header
	header := make([]byte, 6)
	if _, err := io.ReadFull(file, header); err != nil {
		return fmt.Errorf("failed to read RDB header: %w", err)
	}
	if string(header[:5]) != rdbMagic {
		return fmt.Errorf("invalid RDB magic: %s", string(header[:5]))
	}
	if header[5] != rdbVersion {
		return fmt.Errorf("unsupported RDB version: %d", header[5])
	}

	// Clear current data in all shards
	for _, shard := range s.shards {
		shard.mu.Lock()
		for key := range shard.data {
			delete(shard.data, key)
		}
		shard.mu.Unlock()
	}

	// Read entries until EOF
	keyCount := 0
	for {
		key, entry, err := readEntry(file)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return fmt.Errorf("failed to read RDB entry: %w", err)
		}
		if entry == nil {
			break
		}

		if !entryIsLive(entry) {
			continue
		}

		shard := s.getShard(key)
		shard.mu.Lock()
		// put also registers the entry in the shard's expiry heap so active
		// expiry works immediately after a restart.
		shard.put(key, entry)
		shard.mu.Unlock()
		keyCount++
	}

	slog.Info("rdb file loaded", "keys", keyCount, "path", filename, "component", "rdb")
	return nil
}

func readEntry(file *os.File) (string, *Entry, error) {
	// Read key length
	var keyLen uint32
	if err := binary.Read(file, binary.BigEndian, &keyLen); err != nil {
		if errors.Is(err, io.EOF) {
			return "", nil, err
		}
		return "", nil, err
	}

	// Read key
	key := make([]byte, keyLen)
	if _, err := io.ReadFull(file, key); err != nil {
		return "", nil, err
	}

	// Read type byte
	typeByte := make([]byte, 1)
	if _, err := io.ReadFull(file, typeByte); err != nil {
		return "", nil, err
	}

	// Read value length
	var valueLen uint32
	if err := binary.Read(file, binary.BigEndian, &valueLen); err != nil {
		return "", nil, err
	}

	// Read value
	valueBytes := make([]byte, valueLen)
	if _, err := io.ReadFull(file, valueBytes); err != nil {
		return "", nil, err
	}

	var value interface{}
	switch typeByte[0] {
	case 0:
		value = string(valueBytes)
	case 1:
		if len(valueBytes) != 8 {
			return "", nil, fmt.Errorf("invalid int64 value length: %d", len(valueBytes))
		}
		value = int64(binary.BigEndian.Uint64(valueBytes))
	case 2:
		hash, err := deserializeHash(valueBytes)
		if err != nil {
			return "", nil, err
		}
		value = hash
	case 3: // List
		reader := bytes.NewReader(valueBytes)
		var numElems uint32
		if err := binary.Read(reader, binary.BigEndian, &numElems); err != nil {
			return "", nil, fmt.Errorf("failed to read list element count: %w", err)
		}
		list := NewList()
		for i := uint32(0); i < numElems; i++ {
			var elemLen uint32
			if err := binary.Read(reader, binary.BigEndian, &elemLen); err != nil {
				return "", nil, fmt.Errorf("failed to read list element length: %w", err)
			}
			elemBytes := make([]byte, elemLen)
			if _, err := io.ReadFull(reader, elemBytes); err != nil {
				return "", nil, fmt.Errorf("failed to read list element: %w", err)
			}
			list.elements = append(list.elements, string(elemBytes))
		}
		value = list
	default:
		return "", nil, fmt.Errorf("unknown type byte: %d", typeByte[0])
	}

	// Read has_expiry
	hasExpiry := make([]byte, 1)
	if _, err := io.ReadFull(file, hasExpiry); err != nil {
		return "", nil, err
	}

	var expiry *time.Time
	if hasExpiry[0] == 1 {
		var expiryNs int64
		if err := binary.Read(file, binary.BigEndian, &expiryNs); err != nil {
			return "", nil, err
		}
		t := time.Unix(0, expiryNs)
		expiry = &t
	}

	return string(key), &Entry{
		Value:     value,
		ExpiresAt: expiry,
	}, nil
}

func deserializeHash(data []byte) (*Hash, error) {
	if len(data) < 4 {
		return nil, fmt.Errorf("invalid hash data")
	}
	buf := bytes.NewReader(data)
	var numFields uint32
	if err := binary.Read(buf, binary.BigEndian, &numFields); err != nil {
		return nil, err
	}

	h := NewHash()
	for i := 0; i < int(numFields); i++ {
		var fkLen uint32
		if err := binary.Read(buf, binary.BigEndian, &fkLen); err != nil {
			return nil, err
		}
		fk := make([]byte, fkLen)
		if _, err := io.ReadFull(buf, fk); err != nil {
			return nil, err
		}
		var fvLen uint32
		if err := binary.Read(buf, binary.BigEndian, &fvLen); err != nil {
			return nil, err
		}
		fv := make([]byte, fvLen)
		if _, err := io.ReadFull(buf, fv); err != nil {
			return nil, err
		}
		h.Fields[string(fk)] = string(fv)
	}
	return h, nil
}
