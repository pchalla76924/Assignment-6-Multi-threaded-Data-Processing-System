# Assignment 6 - Multi-threaded Data Processing System
This repository contains Java and Go implementations of a concurrent data processing system using 10 tasks and 3 workers.
## Java
Uses `ExecutorService`, `ReentrantLock`, `try-catch`, and try-with-resources.
```bash
cd java
javac DataProcessingSystem.java
java DataProcessingSystem
```
## Go
Uses goroutines, channels, `sync.WaitGroup`, explicit error checks, and `defer`.
```bash
cd go
go run main.go
```
Both programs create `results.txt` in their current directory.
