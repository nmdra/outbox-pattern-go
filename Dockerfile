FROM golang:1.26.1-alpine3.23

WORKDIR /app 

COPY go.mod ./ 

RUN go mod download && go mod verify 

COPY . . 

RUN go build -o /main ./cmd/relay

CMD ["/main"]
