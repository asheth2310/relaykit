.PHONY: build test cover fuzz bench docker
build:
	go build -o bin/relayd ./cmd/relayd
	go build -o bin/relaybench ./cmd/relaybench
test:
	go vet ./...
	go test -race -count=1 ./...
cover:
	go test -count=1 -coverpkg=./protocol,./broker,./server,./presence,./client,./metrics -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out | tail -1
fuzz:
	go test -run=^$$ -fuzz=FuzzRead -fuzztime=30s ./protocol
bench: build
	./bin/relaybench -pubs 2 -subs 8 -size 256 -rate 80000 -d 8s
docker:
	docker build -t relaykit .
