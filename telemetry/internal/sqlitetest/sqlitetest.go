//go:build !nosqlite3

// Package sqlitetest provides minimal cgo helpers to open and run statements
// against SQLite databases with default or custom-named VFSes.
package sqlitetest

/*
#cgo LDFLAGS: -lsqlite3
#include <stdlib.h>
#include <string.h>
#include <sqlite3.h>

static sqlite3_vfs *register_alias_vfs(const char *name) {
	sqlite3_vfs *base = sqlite3_vfs_find(NULL);
	if (base == NULL) {
		return NULL;
	}
	sqlite3_vfs *copy = (sqlite3_vfs *)malloc(sizeof(sqlite3_vfs));
	if (copy == NULL) {
		return NULL;
	}
	memcpy(copy, base, sizeof(sqlite3_vfs));
	copy->pNext = NULL;
	copy->zName = strdup(name);
	if (copy->zName == NULL) {
		free(copy);
		return NULL;
	}
	if (sqlite3_vfs_register(copy, 0) != SQLITE_OK) {
		free((void *)copy->zName);
		free(copy);
		return NULL;
	}
	return copy;
}

static void unregister_alias_vfs(sqlite3_vfs *vfs) {
	if (vfs == NULL) {
		return;
	}
	sqlite3_vfs_unregister(vfs);
	free((void *)vfs->zName);
	free(vfs);
}
*/
import "C"

import (
	"testing"
	"unsafe"
)

// DB wraps a SQLite connection.
type DB struct {
	db *C.sqlite3
}

// RegisterVFS clones SQLite's default VFS under the given name for the
// duration of the test.
func RegisterVFS(t *testing.T, name string) {
	t.Helper()
	cname := C.CString(name)
	defer C.free(unsafe.Pointer(cname))
	vfs := C.register_alias_vfs(cname)
	if vfs == nil {
		t.Fatalf("register_alias_vfs(%q) failed", name)
	}
	t.Cleanup(func() {
		C.unregister_alias_vfs(vfs)
	})
}

// Open creates a new in-memory SQLite database on the default VFS.
func Open(t *testing.T) *DB {
	t.Helper()
	var db *C.sqlite3
	name := C.CString(":memory:")
	defer C.free(unsafe.Pointer(name))
	if rc := C.sqlite3_open(name, &db); rc != 0 {
		t.Fatalf("sqlite3_open: %s", C.GoString(C.sqlite3_errmsg(db)))
	}
	return &DB{db: db}
}

// OpenWithVFS opens a SQLite database file using the named VFS.
func OpenWithVFS(t *testing.T, path, vfsName string) *DB {
	t.Helper()
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	var cvfs *C.char
	if vfsName != "" {
		cvfs = C.CString(vfsName)
		defer C.free(unsafe.Pointer(cvfs))
	}
	var db *C.sqlite3
	flags := C.int(C.SQLITE_OPEN_READWRITE | C.SQLITE_OPEN_CREATE)
	if rc := C.sqlite3_open_v2(cpath, &db, flags, cvfs); rc != 0 {
		msg := "unknown error"
		if db != nil {
			msg = C.GoString(C.sqlite3_errmsg(db))
			C.sqlite3_close(db)
		}
		t.Fatalf("sqlite3_open_v2(%q, vfs=%q): %s", path, vfsName, msg)
	}
	return &DB{db: db}
}

// Close closes the underlying connection.
func (d *DB) Close() { C.sqlite3_close(d.db) }

// Exec runs a single SQL statement.
func (d *DB) Exec(t *testing.T, sql string) {
	t.Helper()
	csql := C.CString(sql)
	defer C.free(unsafe.Pointer(csql))
	var errmsg *C.char
	if rc := C.sqlite3_exec(d.db, csql, nil, nil, &errmsg); rc != 0 {
		msg := C.GoString(errmsg)
		C.sqlite3_free(unsafe.Pointer(errmsg))
		t.Fatalf("sqlite3_exec %q: %s", sql, msg)
	}
}
