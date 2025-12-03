package main

import (
	"context"
	"fmt"
	"strconv"
	"sync"
)

const (
	ProcessesCount int = 5000
)

func main() {
	db, err := NewDB()
	if err != nil {
		panic(fmt.Errorf("failed to create database: %w", err))
	}

	if err := db.InitializeTable(context.Background()); err != nil {
		panic(fmt.Errorf("failed to init database: %w", err))
	}

	ids := process(db)
	if err := checkProcesses(db, ids); err != nil {
		panic(fmt.Errorf("failed to check processes: %w", err))
	}
}

func process(db *DB) map[string]bool {
	ids := make(map[string]bool, ProcessesCount)

	var wg sync.WaitGroup
	for i := 0; i < ProcessesCount; i++ {
		wg.Add(1)

		id := strconv.Itoa(i)
		ids[id] = true

		go func(db *DB, id string, wg *sync.WaitGroup) {
			defer wg.Done()
			if err := db.AppendContent(string(id), ""); err != nil {
				panic(fmt.Errorf("failed to append content %s: %w", id, err))
			}
		}(db, id, &wg)
	}

	wg.Wait()

	return ids
}

func checkProcesses(db *DB, ids map[string]bool) error {
	content, err := db.Content()
	if err != nil {
		return fmt.Errorf("failed to get content: %w", err)
	}

	for id, _ := range ids {
		if _, found := content[id]; !found {
			return fmt.Errorf("process %s not found in content", id)
		}
	}

	fmt.Printf("all processes were found\n%s", content)
	return nil
}
