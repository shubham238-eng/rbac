package db

import (
	"bytes"

	"github.com/dgraph-io/badger/v4"
)

// GrantStore maps a grant ID (scoped by namespace) to a set of user IDs.
//
// It lives in a separate BadgerDB instance so its 128 MB RAM budget does
// not compete with the main 1.5 GB permissions store.
//
// Key schema:
//
//	"gi:<namespace>:<grantID>"
//
// Value encoding:
//
//	userIDs joined by a null byte (\x00).
//	e.g. "alice\x00bob\x00charlie"
//
// Null bytes are used because userIDs are guaranteed not to contain them,
// and join/split round-trips with zero allocations.
type GrantStore struct {
	db *badger.DB
}

// NewGrantStore opens (or creates) the grant BadgerDB at dir.
//
//   - memTableSizeBytes: RAM budget for the LSM memtable (128 MB recommended).
//   - valueThreshold:    values smaller than this are kept in the LSM tree
//     (RAM); larger ones spill to the value-log on SSD.
func NewGrantStore(dir string, memTableSizeBytes, valueThreshold int64) (*GrantStore, error) {
	opts := badger.DefaultOptions(dir).
		WithLogger(nil).
		WithMemTableSize(memTableSizeBytes).
		WithValueThreshold(valueThreshold)

	db, err := badger.Open(opts)
	if err != nil {
		return nil, err
	}

	return &GrantStore{db: db}, nil
}

// Close cleanly shuts down the underlying BadgerDB.
func (g *GrantStore) Close() error {
	return g.db.Close()
}

// SetUsers replaces the entire user list for a grant.
// Passing an empty slice is equivalent to DeleteGrant.
func (g *GrantStore) SetUsers(namespace, grantID string, users []string) error {
	key := grantKey(namespace, grantID)
	if len(users) == 0 {
		return g.db.Update(func(txn *badger.Txn) error {
			err := txn.Delete(key)
			if err == badger.ErrKeyNotFound {
				return nil
			}
			return err
		})
	}
	return g.db.Update(func(txn *badger.Txn) error {
		return txn.Set(key, encodeUsers(users))
	})
}

// AddUser appends userID to the grant's user list if not already present.
// The operation is atomic: the read and write happen inside a single transaction.
func (g *GrantStore) AddUser(namespace, grantID, userID string) error {
	key := grantKey(namespace, grantID)
	return g.db.Update(func(txn *badger.Txn) error {
		users, err := readUsers(txn, key)
		if err != nil {
			return err
		}
		// Deduplicate – no-op if already present.
		for _, u := range users {
			if u == userID {
				return nil
			}
		}
		users = append(users, userID)
		return txn.Set(key, encodeUsers(users))
	})
}

// RemoveUser removes userID from the grant's user list.
// If the list becomes empty the key is deleted. Returns nil if the user was
// not present (idempotent).
func (g *GrantStore) RemoveUser(namespace, grantID, userID string) error {
	key := grantKey(namespace, grantID)
	return g.db.Update(func(txn *badger.Txn) error {
		users, err := readUsers(txn, key)
		if err != nil {
			return err
		}

		filtered := users[:0]
		for _, u := range users {
			if u != userID {
				filtered = append(filtered, u)
			}
		}
		if len(filtered) == len(users) {
			return nil // userID was not in the list
		}
		if len(filtered) == 0 {
			return txn.Delete(key)
		}
		return txn.Set(key, encodeUsers(filtered))
	})
}

// GetUsers returns the current user list for the grant.
// Returns an empty (non-nil) slice when the grant does not exist.
func (g *GrantStore) GetUsers(namespace, grantID string) ([]string, error) {
	key := grantKey(namespace, grantID)
	var users []string
	err := g.db.View(func(txn *badger.Txn) error {
		var err error
		users, err = readUsers(txn, key)
		return err
	})
	if users == nil {
		users = []string{}
	}
	return users, err
}

// DeleteGrant removes the grant entry entirely.
// Returns nil if the grant did not exist (idempotent).
func (g *GrantStore) DeleteGrant(namespace, grantID string) error {
	key := grantKey(namespace, grantID)
	return g.db.Update(func(txn *badger.Txn) error {
		err := txn.Delete(key)
		if err == badger.ErrKeyNotFound {
			return nil
		}
		return err
	})
}

// ── helpers ───────────────────────────────────────────────────────────────────

// grantKey returns "gi:<namespace>:<grantID>".
func grantKey(namespace, grantID string) []byte {
	return []byte("gi:" + namespace + ":" + grantID)
}

// encodeUsers serialises a []string as null-byte-delimited bytes.
// e.g. ["alice","bob"] → []byte("alice\x00bob")
func encodeUsers(users []string) []byte {
	if len(users) == 0 {
		return []byte{}
	}
	total := len(users) - 1 // null separators
	for _, u := range users {
		total += len(u)
	}
	buf := make([]byte, 0, total)
	for i, u := range users {
		if i > 0 {
			buf = append(buf, 0x00)
		}
		buf = append(buf, u...)
	}
	return buf
}

// decodeUsers deserialises null-byte-delimited bytes into a []string.
func decodeUsers(data []byte) []string {
	if len(data) == 0 {
		return []string{}
	}
	parts := bytes.Split(data, []byte{0x00})
	users := make([]string, len(parts))
	for i, p := range parts {
		users[i] = string(p)
	}
	return users
}

// readUsers fetches and decodes the user list at key inside txn.
// Returns nil (not an error) when the key does not exist.
func readUsers(txn *badger.Txn, key []byte) ([]string, error) {
	item, err := txn.Get(key)
	if err == badger.ErrKeyNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	val, err := item.ValueCopy(nil)
	if err != nil {
		return nil, err
	}
	return decodeUsers(val), nil
}
