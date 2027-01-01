FROM golang:1.23.12-alpine AS build
WORKDIR /src
COPY sdk/go /src/sdk/go
COPY samples/offboarding/go /samples/offboarding/go
WORKDIR /samples/offboarding/go
RUN go mod download
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/go-offboarding .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/go-offboarding /go-offboarding
USER 65532:65532
ENTRYPOINT ["/go-offboarding"]
