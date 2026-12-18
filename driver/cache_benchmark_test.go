package driver

import (
	"fmt"
	"testing"
)

func BenchmarkStmtCacheLookup(b *testing.B) {
	for _, size := range []int{16, 256, 2048} {
		b.Run(fmt.Sprintf("entries=%d", size), func(b *testing.B) {
			cache := newStmtCache(size, nil)
			queries := make([]string, size)
			for i := range queries {
				queries[i] = fmt.Sprintf("SELECT value FROM table_%d WHERE id = ?;", i)
				if _, err := cache.put(queries[i], true, &stmtRef{stmt: &Stmt{}}); err != nil {
					b.Fatal(err)
				}
			}

			b.Run("exact", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					query := queries[i%size]
					if ref, n := cache.get(query); ref == nil || n != len(query) {
						b.Fatal("exact statement not found")
					}
				}
			})
			b.Run("compound", func(b *testing.B) {
				query := queries[size/2] + " SELECT 1;"
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if ref, n := cache.get(query); ref == nil || n != len(queries[size/2]) {
						b.Fatal("compound statement prefix not found")
					}
				}
			})
			b.Run("miss", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					if ref, n := cache.get("SELECT missing FROM unknown_table;"); ref != nil || n != 0 {
						b.Fatal("unexpected statement found")
					}
				}
			})
		})
	}
}
