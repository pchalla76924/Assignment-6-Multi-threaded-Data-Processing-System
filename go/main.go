package main

import (
    "bufio"
    "fmt"
    "os"
    "sync"
    "time"
)

type Task struct { ID int }
type Result struct { Message string }

func worker(id int, tasks <-chan Task, results chan<- Result, wg *sync.WaitGroup) {
    defer wg.Done()
    fmt.Printf("Worker %d started.\n", id)
    defer fmt.Printf("Worker %d finished.\n", id)

    for task := range tasks {
        fmt.Printf("Worker %d processing Task %d\n", id, task.ID)
        time.Sleep(200 * time.Millisecond)
        msg := fmt.Sprintf("Worker %d completed Task %d", id, task.ID)
        results <- Result{Message: msg}
        fmt.Println(msg)
    }
}

func writeResults(filename string, results []Result) error {
    file, err := os.Create(filename)
    if err != nil { return fmt.Errorf("create output file: %w", err) }
    defer file.Close()

    writer := bufio.NewWriter(file)
    defer writer.Flush()
    for _, result := range results {
        if _, err := writer.WriteString(result.Message + "\n"); err != nil {
            return fmt.Errorf("write result: %w", err)
        }
    }
    return nil
}

func main() {
    const workerCount = 3
    const taskCount = 10
    tasks := make(chan Task, taskCount)
    results := make(chan Result, taskCount)
    var wg sync.WaitGroup

    fmt.Println("Starting Go Data Processing System...")
    wg.Add(workerCount)
    for i := 1; i <= workerCount; i++ {
        go worker(i, tasks, results, &wg)
    }

    for i := 1; i <= taskCount; i++ { tasks <- Task{ID: i} }
    close(tasks)

    go func() { wg.Wait(); close(results) }()

    collected := make([]Result, 0, taskCount)
    for result := range results { collected = append(collected, result) }

    if err := writeResults("results.txt", collected); err != nil {
        fmt.Fprintf(os.Stderr, "File I/O error: %v\n", err)
        return
    }
    fmt.Println("All tasks completed successfully.")
    fmt.Printf("Processed tasks: %d\n", len(collected))
    fmt.Println("Results saved to results.txt")
}
