package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
	"github.com/fsnotify/fsnotify" 
)

func watchDirectory(path string,jobs chan<- string){
	seen := make(map[string]bool)
	for{
		files,_ := os.ReadDir(path)
		for _,file := range files {
			 // if not folder
			if !file.IsDir(){
				fullPath := filepath.Join(path,file.Name())

				// send only if not already processed
				if !seen[fullPath]{
					seen[fullPath] = true
					jobs <- fullPath
				} 

			}
		}
        time.Sleep(time.Second * 2) // polling interval
	}
}

func worker(id int,jobs <-chan string, wg *sync.WaitGroup, result chan<- string){
	defer wg.Done()

	for file := range jobs{
		// process file here
		data,err := os.ReadFile(file)
		if err != nil {
			result <- fmt.Sprintf("[Worker %d] ERROR reading %s",id,file)
			continue
		}

		// simulate processing
		time.Sleep(1 * time.Second)

		// move file to processed/
		dest := "processed/" + filepath.Base(file)
		err = os.Rename(file,dest)
		if err != nil {
			result <- fmt.Sprintf("[worker %d] ERROR moving %s",id,file)
			continue

		}
		result <- fmt.Sprintf("[Worker %d] processed: %s {%d bytes}",id,file,len(data))
	}
}

func logger(results <- chan string){
	logFile,_ := os.OpenFile("process.log",os.O_CREATE|os.O_WRONLY|os.O_APPEND,0644)
	defer logFile.Close()
	w:= io.Writer(logFile)

	for res:= range results {
		fmt.Fprintln(w,res)
		fmt.Println(res)
	}
}

func main(){
     var wg sync.WaitGroup
	 jobs := make(chan string)
     results := make(chan string)
	//3 types of go routines 
	//3 worker
	for i:=0; i<3; i++{
        wg.Add(1)
		go worker(i,jobs,&wg,results)
	}
	
	go logger(results)

	go watchDirectory("watch",jobs)

	wg.Wait()
     close(results)
}
