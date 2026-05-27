For running the code, I do a split terminal in Visual Studio (VSCO), split 2 ways. In the first terminal, I run main.go, which houses the dispatcher and consolidator. In the second terminal, I first “cd” into the filserver folder from 
the main project folder. I then run fileserver.go, which houses the fileserver. To run all of the worker processes, starting at the same time, I use Windows PowerShell. Simply “cd” into my main project folder and then “cd” again into 
my worker folder.


cd fileserver (to enter folder):
What to run in terminal for FileServer (fileserver.go):
go run fileserver.go C:\Users\Owner\Documents\golang\project2_jkeyser\primes_config.txt

What to run in terminal for Dispatcher and Consolidator (main.go):
go run main.go 64KB 4KB C:\Users\Owner\Documents\golang\project2_jkeyser\1GBRandomIntegers.dat C:\Users\Owner\Documents\golang\project2_jkeyser\primes_config.txt

Using 8 workers: 
1..8 | ForEach-Object {
    Start-Process powershell -ArgumentList 'go run worker.go 4KB C:\Users\Owner\Documents\golang\project2_jkeyser\primes_config.txt'
}



STEPS FOR WRITING TO A FILE:
1. Open Visual Studio Code (VSCO)
2. Use cd in the terminal to change into the "project2_jkeyser" directory and then cd again to change into "project2_build_data_file_randomly" directory. The main.go file for writing will be there
3. Click on the .go file
4. Hit run

**NOTES FOR INTERACTING WITH MY PROGRAM PROMPTS FOR WRITING TO A FILE**
1. Add .dat to the end of the file you want to write to
2. Enter the amount of integers you want to write to the file



Builds the Go code from the "primes.proto" file (I included the Go code with my submission, but this is how I built it):
protoc --go_out=. --go-grpc_out=. primes.proto



Install these because they are plugins that generate Go code from the .proto file:
Creates Go structs for messages:
"go install google.golang.org/protobuf/cmd/protoc-gen-go@latest" in the terminal
Creates Go RPC functions:
"go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest" in the terminal


Installing Protoc (the actual compiler):
1. Go to link: https://github.com/protocolbuffers/protobuf/releases
2. Go to Assets -> download protoc-25.9-win64.zip
3. Take the contents out, create a protoc folder and put the contents into there (C:\protoc)
4. Go to "Edit the system environment variables"
5. Click "Environment Variables"
6. Double click "Path" under "System variables"
7. Click "New"
8. Paste in the path to the folder: C:\protoc\bin
9. Restart Visual Studio Code


Installing these libraries:
1. "google.golang.org/grpc"
2. "google.golang.org/grpc/codes"
3. "google.golang.org/grpc/status"
4. "google.golang.org/protobuf/reflect/protoreflect"
5. "google.golang.org/protobuf/runtime/protoimpl"
"go mod tiny" in the terminal


