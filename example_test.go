package dblocker_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/imclaren/dblocker"
)

// This example shows that a reader of an id waits while a writer of the
// same id holds the database, and that it proceeds when the writer releases
// it. The "mock" driver stands in for a real database, such as "sqlite3"
// with its driver imported by the program.
func Example() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store, err := dblocker.New(ctx, "mock", "", false)
	if err != nil {
		log.Fatal(err)
	}
	userID := "123"

	// The writer takes exclusive access to the database of user 123.
	release, db, err := store.RWGetDBx(userID, ctx, "writer")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("writer has the database:", db != nil)

	// A reader of the same user waits until the writer releases the database.
	done := make(chan struct{})
	go func() {
		defer close(done)
		releaseRead, _, err := store.ReadGetDBx(userID, ctx, "reader")
		if err != nil {
			log.Fatal(err)
		}
		defer releaseRead()
		fmt.Println("reader has the database")
	}()

	time.Sleep(200 * time.Millisecond)
	fmt.Println("writer releases the database")
	release()
	<-done

	// Output:
	// writer has the database: true
	// writer releases the database
	// reader has the database
}

// This example shows that several readers of the same id hold the shared
// database at the same time.
func ExampleStore_ReadGetDB() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store, err := dblocker.New(ctx, "mock", "", false)
	if err != nil {
		log.Fatal(err)
	}

	release1, db1, err := store.ReadGetDB(int64(7), ctx, "first reader")
	if err != nil {
		log.Fatal(err)
	}
	defer release1()
	release2, db2, err := store.ReadGetDB(int64(7), ctx, "second reader")
	if err != nil {
		log.Fatal(err)
	}
	defer release2()

	fmt.Println("both readers share one database:", db1 == db2)
	// Output:
	// both readers share one database: true
}
